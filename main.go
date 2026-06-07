// image-warmer-operator watches Pods cluster-wide, computes the set of
// container image references in use that are not already kept warm by
// being part of long-running pods, and ensures a single DaemonSet
// keeps every such image cached on every node's container runtime.
//
// It works by referencing each image as a Kubernetes ImageVolume
// volume source on the warmer DaemonSet's pod template. The kubelet
// pulls the image to mount it, and treats the volume reference as
// "image in use", so its image-GC machinery won't evict the image
// even under disk pressure. None of the warmed images are ever
// executed; the pod's actual container is a tiny holder that just
// sleeps forever.
//
// The motivating use case is cold-boot resilience for a small home
// cluster, where workloads can be rescheduled to a node that doesn't
// yet have the image cached, at a moment when the public registry
// the image came from is unreachable. With image-warmer running, the
// rescheduled pod finds the image locally and starts without ever
// contacting a registry.
//
// See https://kubernetes.io/docs/concepts/storage/volumes/#image for
// the ImageVolume feature.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	annotationManagedBy = "image-warmer.bradfitz.com/managed-by"
	annotationSpecHash  = "image-warmer.bradfitz.com/spec-hash"
	annotationImages    = "image-warmer.bradfitz.com/images"

	defaultDSName    = "image-warmer"
	defaultHolderCmd = "exec sleep infinity"
)

func main() {
	var (
		namespace = flag.String("namespace", "image-warmer",
			"Namespace in which to manage the warmer DaemonSet.")
		dsName = flag.String("daemonset-name", defaultDSName,
			"Name of the warmer DaemonSet.")
		holderImage = flag.String("holder-image", "",
			"Image reference for the holder container (must already be cached on every node; recommended: a tiny alpine-derived image like one of your own helpers). Must include a tag or digest.")
		excludePrefixes = flag.String("exclude-prefixes", "",
			"Comma-separated list of image-ref prefixes to skip. Images whose ref starts with one of these are never added to the warmer.")
		resync = flag.Duration("resync", 5*time.Minute,
			"Resync interval. Reconciliation also runs on every Pod add/update/delete.")
		kubeconfig = flag.String("kubeconfig", "",
			"Path to kubeconfig file (only for out-of-cluster development).")
	)
	flag.Parse()

	if *holderImage == "" {
		log.Fatal("--holder-image is required")
	}

	excludes := parseExcludes(*excludePrefixes)

	cfg, err := loadKubeConfig(*kubeconfig)
	if err != nil {
		log.Fatalf("load kube config: %v", err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Fatalf("kubernetes.NewForConfig: %v", err)
	}

	factory := informers.NewSharedInformerFactory(client, *resync)
	podInf := factory.Core().V1().Pods().Informer()
	podLister := factory.Core().V1().Pods().Lister()

	trigger := make(chan struct{}, 1)
	notify := func() {
		select {
		case trigger <- struct{}{}:
		default:
		}
	}
	podInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(_ interface{}) { notify() },
		UpdateFunc: func(_, _ interface{}) { notify() },
		DeleteFunc: func(_ interface{}) { notify() },
	})

	ctx := context.Background()
	stop := make(chan struct{})
	factory.Start(stop)
	if !cache.WaitForCacheSync(stop, podInf.HasSynced) {
		log.Fatal("informer cache did not sync")
	}

	cfgRef := operatorConfig{
		namespace:   *namespace,
		dsName:      *dsName,
		holderImage: *holderImage,
		excludes:    excludes,
	}

	log.Printf("image-warmer-operator: starting (namespace=%s daemonset=%s resync=%s)",
		*namespace, *dsName, resync)

	// Kick off an initial reconcile.
	notify()

	debounce := 2 * time.Second
	timer := time.NewTicker(*resync)
	defer timer.Stop()

	for {
		select {
		case <-trigger:
			// Coalesce a burst of pod events.
			time.Sleep(debounce)
			// Drain any extra signals that arrived during the sleep.
			select {
			case <-trigger:
			default:
			}
		case <-timer.C:
		}

		if err := reconcile(ctx, client, podLister, cfgRef); err != nil {
			log.Printf("reconcile: %v", err)
		}
	}
}

type operatorConfig struct {
	namespace   string
	dsName      string
	holderImage string
	excludes    []string
}

func loadKubeConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}

func parseExcludes(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func reconcile(ctx context.Context, client kubernetes.Interface, podLister corev1listers.PodLister, cfg operatorConfig) error {
	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("list pods: %v", err)
	}

	imageSet := make(map[string]bool, 32)
	for _, p := range pods {
		// Skip our own DaemonSet's pods - they reference all the warmed
		// images already, so including them would be a no-op except for
		// the warmer's own holder image (which is part of the spec
		// regardless).
		if p.Namespace == cfg.namespace && p.Labels["app"] == cfg.dsName {
			continue
		}
		for _, c := range p.Spec.Containers {
			if cfg.shouldWarm(c.Image) {
				imageSet[c.Image] = true
			}
		}
		for _, c := range p.Spec.InitContainers {
			if cfg.shouldWarm(c.Image) {
				imageSet[c.Image] = true
			}
		}
	}

	images := make([]string, 0, len(imageSet))
	for img := range imageSet {
		images = append(images, img)
	}
	sort.Strings(images)

	desired := renderDaemonSet(cfg, images)

	existing, err := client.AppsV1().DaemonSets(cfg.namespace).Get(ctx, cfg.dsName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		log.Printf("creating DaemonSet %s/%s with %d images", cfg.namespace, cfg.dsName, len(images))
		_, err := client.AppsV1().DaemonSets(cfg.namespace).Create(ctx, desired, metav1.CreateOptions{})
		return err
	case err != nil:
		return fmt.Errorf("get daemonset: %v", err)
	}

	if existing.Annotations[annotationSpecHash] == desired.Annotations[annotationSpecHash] {
		// Nothing changed since last reconcile.
		return nil
	}

	log.Printf("updating DaemonSet %s/%s (%d images)", cfg.namespace, cfg.dsName, len(images))
	desired.ResourceVersion = existing.ResourceVersion
	_, err = client.AppsV1().DaemonSets(cfg.namespace).Update(ctx, desired, metav1.UpdateOptions{})
	return err
}

func (c operatorConfig) shouldWarm(img string) bool {
	if img == c.holderImage {
		// Already on every node by virtue of being the warmer's own container.
		return false
	}
	for _, ex := range c.excludes {
		if strings.HasPrefix(img, ex) {
			return false
		}
	}
	return true
}

func volumeName(img string) string {
	sum := sha256.Sum256([]byte(img))
	return "warm-" + hex.EncodeToString(sum[:4])
}

func renderDaemonSet(cfg operatorConfig, images []string) *appsv1.DaemonSet {
	volumes := make([]corev1.Volume, 0, len(images))
	mounts := make([]corev1.VolumeMount, 0, len(images))
	for _, img := range images {
		name := volumeName(img)
		volumes = append(volumes, corev1.Volume{
			Name: name,
			VolumeSource: corev1.VolumeSource{
				Image: &corev1.ImageVolumeSource{
					Reference:  img,
					PullPolicy: corev1.PullIfNotPresent,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: "/warm/" + name,
			ReadOnly:  true,
		})
	}

	gracePeriod := int64(1)

	spec := appsv1.DaemonSetSpec{
		Selector: &metav1.LabelSelector{
			MatchLabels: map[string]string{"app": cfg.dsName},
		},
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{"app": cfg.dsName},
			},
			Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: &gracePeriod,
				Tolerations: []corev1.Toleration{
					{Operator: corev1.TolerationOpExists},
				},
				Containers: []corev1.Container{{
					Name:            "hold",
					Image:           cfg.holderImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{"sh", "-c", defaultHolderCmd},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1m"),
							corev1.ResourceMemory: resource.MustParse("4Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("16Mi"),
						},
					},
					VolumeMounts: mounts,
				}},
				Volumes: volumes,
			},
		},
	}

	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.dsName,
			Namespace: cfg.namespace,
			Labels:    map[string]string{"app": cfg.dsName},
			Annotations: map[string]string{
				annotationManagedBy: "image-warmer-operator",
				annotationImages:    strings.Join(images, ","),
			},
		},
		Spec: spec,
	}
	ds.Annotations[annotationSpecHash] = specHash(ds)
	return ds
}

// specHash returns a hex digest covering the parts of the DaemonSet we
// own. Used to detect "no real change" reconciles without bumping the
// generation and rolling the pods.
func specHash(ds *appsv1.DaemonSet) string {
	b, _ := json.Marshal(struct {
		Holder string
		Images string
	}{
		Holder: ds.Spec.Template.Spec.Containers[0].Image,
		Images: ds.Annotations[annotationImages],
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}
