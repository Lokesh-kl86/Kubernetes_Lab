package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/client-go/util/workqueue"
)

const managedLabel = "klu.edu/managed"
const cmName = "welcome"

func main() {
	// 1. Connect to the cluster using the same kubeconfig file kubectl uses.
	kubeconfig := flag.String("kubeconfig", homedir.HomeDir()+"/.kube/config", "path to kubeconfig")
	flag.Parse()

	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		panic(err)
	}
	client := kubernetes.NewForConfigOrDie(config)

	// 2. Create informers: one list+watch per resource type, with a local cache.
	factory := informers.NewSharedInformerFactory(client, 10*time.Minute)
	nsInformer := factory.Core().V1().Namespaces()
	cmInformer := factory.Core().V1().ConfigMaps()

	// 3. Create the work queue. It holds namespace NAMES (keys), not whole objects.
	queue := workqueue.NewTypedRateLimitingQueue(
		workqueue.DefaultTypedControllerRateLimiter[string](),
	)

	// 4. Event handlers only put keys on the queue; the real work happens later in reconcile().
	nsInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			queue.Add(obj.(*corev1.Namespace).Name)
		},
		UpdateFunc: func(_, obj interface{}) {
			queue.Add(obj.(*corev1.Namespace).Name)
		},
	})

	cmInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj interface{}) {
			if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == cmName {
				queue.Add(cm.Namespace)
			}
		},
	})

	// 5. Start the informers and wait until both caches are filled (the initial LIST is done).
	stop := make(chan struct{})
	defer close(stop)

	factory.Start(stop)
	if !cache.WaitForCacheSync(
		stop,
		nsInformer.Informer().HasSynced,
		cmInformer.Informer().HasSynced,
	) {
		panic("caches did not sync")
	}
	fmt.Println("welcome-controller started; waiting for work...")

	// 6. Worker loop: keep taking keys from the queue and reconciling them.
	lister := nsInformer.Lister()
	wait.Until(func() {
		for processNextItem(queue, client, lister) {
		}
	}, time.Second, stop)
}

func processNextItem(
	queue workqueue.TypedRateLimitingInterface[string],
	client kubernetes.Interface,
	lister corelisters.NamespaceLister,
) bool {
	name, shutdown := queue.Get()
	if shutdown {
		return false
	}
	defer queue.Done(name)

	if err := reconcile(client, lister, name); err != nil {
		fmt.Println("error reconciling", name, ":", err, "- will retry")
		queue.AddRateLimited(name)
		return true
	}

	queue.Forget(name)
	return true
}

func reconcile(
	client kubernetes.Interface,
	lister corelisters.NamespaceLister,
	name string,
) error {
	ns, err := lister.Get(name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if ns.Labels[managedLabel] != "true" {
		return nil
	}

	// Desired object: a ConfigMap named "welcome" in this namespace.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cmName,
			Namespace: name,
		},
		Data: map[string]string{
			"message": "Welcome to " + name + " - managed by KLU controller",
		},
	}

	_, err = client.CoreV1().ConfigMaps(name).Create(
		context.Background(),
		cm,
		metav1.CreateOptions{},
	)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err == nil {
		fmt.Println("created ConfigMap", cmName, "in namespace", name)
	}
	return err
}
