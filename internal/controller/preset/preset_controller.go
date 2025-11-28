/*
Copyright 2020 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUTHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package preset

import (
	"context"
	"strconv"

	"github.com/pkg/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/crossplane/crossplane-runtime/pkg/reconciler/managed"
	"github.com/crossplane/crossplane-runtime/pkg/resource"
	"github.com/crossplane/crossplane-runtime/pkg/event"
	"github.com/crossplane/crossplane-runtime/pkg/controller"
	"github.com/crossplane/crossplane-runtime/pkg/connection"
	"github.com/crossplane/crossplane-runtime/pkg/feature"
	"k8s.io/apimachinery/pkg/api/meta"

	artisto "github.com/artisto/artisto-client-go/artisto-go-client"
	"github.com/footprint-it-solutions/provider-artisto/apis/v1alpha1"
	"github.com/footprint-it-solutions/provider-artisto/internal/controller/config"
)

const (
	errNotPreset    = "managed resource is not a Preset custom resource"
	errTrackPCUsage = "cannot track ProviderConfig usage"
	errGetPC        = "cannot get ProviderConfig"
	errGetCreds     = "cannot get credentials"

	errNewClient = "cannot create new Service"
)

// Setup adds a controller that reconciles Preset managed resources.
func Setup(mgr ctrl.Manager, o controller.Options) error {
	name := managed.ControllerName(v1alpha1.PresetGroupKind)

	cps := []managed.ConnectionPublisher{managed.NewAPISecretPublisher(mgr.GetClient(), mgr.GetScheme())}
	if o.Features.Enabled(feature.EnableAlphaExternalSecretStores) {
		cps = append(cps, connection.NewDetailsManager(mgr.GetClient(), v1alpha1.StoreConfigGroupVersionKind))
	}

	r := managed.NewReconciler(mgr,
		resource.ManagedKind(v1alpha1.PresetGroupVersionKind),
		managed.WithExternalConnecter(&connector{
			kube:         mgr.GetClient(),
			usage:        resource.NewProviderConfigUsageTracker(mgr.GetClient(), &v1alpha1.ProviderConfigUsage{}),
			newServiceFn: func(creds []byte) (interface{}, error) { return artisto.NewClient(string(creds)) },
		}),
		managed.WithLogger(o.Logger.WithValues("controller", name)),
		managed.WithPollInterval(o.PollInterval),
		managed.WithRecorder(event.NewAPIRecorder(mgr.GetEventRecorderFor(name))),
		managed.WithConnectionPublishers(cps...))

	return ctrl.NewControllerManagedBy(mgr).
		Named(name).
		WithOptions(o.ForControllerRuntime()).
		For(&v1alpha1.Preset{}).
		Complete(r)
}

// A connector is expected to produce an ExternalClient when its Connect method
// is called.
type connector struct {
	kube         client.Client
	usage        resource.Tracker
	newServiceFn func(creds []byte) (interface{}, error)
}

// Connect typically produces an ExternalClient by:
// 1. Tracking that the managed resource is using a ProviderConfig.
// 2. Getting the managed resource's ProviderConfig.
// 3. Getting the credentials specified by the ProviderConfig.
// 4. Using the credentials to form a client.
func (c *connector) Connect(ctx context.Context, mg resource.Managed) (managed.ExternalClient, error) {
	cr, ok := mg.(*v1alpha1.Preset)
	if !ok {
		return nil, errors.New(errNotPreset)
	}

	if err := c.usage.Track(ctx, mg); err != nil {
		return nil, errors.Wrap(err, errTrackPCUsage)
	}

	pc := &v1alpha1.ProviderConfig{}
	if err := c.kube.Get(ctx, types.NamespacedName{Name: cr.GetProviderConfigReference().Name}, pc); err != nil {
		return nil, errors.Wrap(err, errGetPC)
	}

	cd := pc.Spec.Credentials
	data, err := resource.CommonCredentialExtractor(ctx, cd.Source, c.kube, cd.CommonCredentialSelectors)
	if err != nil {
		return nil, errors.Wrap(err, errGetCreds)
	}

	svc, err := c.newServiceFn(data)
	if err != nil {
		return nil, errors.Wrap(err, errNewClient)
	}

	return &external{client: svc.(artisto.Client), kube: c.kube}, nil
}

// An ExternalClient observes, then either creates, updates, or deletes an
// external resource to ensure it reflects the managed resource's desired state.
type external struct {
	// A 'client' used to connect to the external resource API. In practice this
	// would be something like an AWS SDK client.
	client artisto.Client

	// A 'client' used to connect to the Kubernetes API.
	kube client.Client
}

func (c *external) Observe(ctx context.Context, mg resource.Managed) (managed.ExternalObservation, error) {
	cr, ok := mg.(*v1alpha1.Preset)
	if !ok {
		return managed.ExternalObservation{}, errors.New(errNotPreset)
	}

	if cr.Status.AtProvider.ID == 0 {
		return managed.ExternalObservation{ResourceExists: false}, nil
	}

	observed, err := c.client.GetPreset(cr.Status.AtProvider.ID)
	if err != nil {
		// TODO: check for 404
		return managed.ExternalObservation{}, errors.Wrap(err, "failed to get preset")
	}

	cr.Status.AtProvider.ID = observed.ID

	return managed.ExternalObservation{
		ResourceExists:   true,
		ResourceUpToDate: isUpToDate(cr.Spec.ForProvider, *observed),
	}, nil
}

func isUpToDate(p v1alpha1.PresetParameters, o artisto.PresetResponse) bool {
	if p.Name != o.Name {
		return false
	}
	// TODO: compare data
	return true
}

func (c *external) Create(ctx context.Context, mg resource.Managed) (managed.ExternalCreation, error) {
	cr, ok := mg.(*v1alpha1.Preset)
	if !ok {
		return managed.ExternalCreation{}, errors.New(errNotPreset)
	}

	resp, err := c.client.AddPreset(artisto.AddPresetRequest{
		Name: cr.Spec.ForProvider.Name,
		Key:  cr.Spec.ForProvider.Key,
		Data: cr.Spec.ForProvider.Data,
	})
	if err != nil {
		return managed.ExternalCreation{}, errors.Wrap(err, "failed to create preset")
	}

	cr.Status.AtProvider.ID = resp.ID
	meta.SetExternalName(cr, strconv.Itoa(resp.ID))

	return managed.ExternalCreation{}, nil
}

func (c *external) Update(ctx context.Context, mg resource.Managed) (managed.ExternalUpdate, error) {
	cr, ok := mg.(*v1alpha1.Preset)
	if !ok {
		return managed.ExternalUpdate{}, errors.New(errNotPreset)
	}

	_, err := c.client.UpdatePreset(cr.Status.AtProvider.ID, artisto.UpdatePresetRequest{
		Name: cr.Spec.ForProvider.Name,
		Data: cr.Spec.ForProvider.Data,
	})
	if err != nil {
		return managed.ExternalUpdate{}, errors.Wrap(err, "failed to update preset")
	}

	return managed.ExternalUpdate{}, nil
}

func (c *external) Delete(ctx context.Context, mg resource.Managed) error {
	cr, ok := mg.(*v1alpha1.Preset)
	if !ok {
		return errors.New(errNotPreset)
	}

	_, err := c.client.DeletePreset(cr.Status.AtProvider.ID)
	if err != nil {
		// TODO: check for 404
		return errors.Wrap(err, "failed to delete preset")
	}

	return nil
}
