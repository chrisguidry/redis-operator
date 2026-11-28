package main

// The Redis resource: one primary and zero or more replicas.
// deploy/redis-crd.yaml is its schema, written by hand, and
// api_redis_crd_test.go checks the two agree.

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	apiGroup   = "redis.guid.foo"
	apiVersion = apiGroup + "/v1alpha1"
	redisKind  = "Redis"
)

var redisResource = kubeResource{apiGroup, "v1alpha1", "redis"}

const (
	engineRedis  = "redis"
	engineValkey = "valkey"
)

// images are the operator's own image, which every pod's init container
// runs to install the instance manager, and the images a Redis runs
// when its spec names none. The defaults come from the operator's
// environment, so a consumer moves them by patching its Deployment,
// without a release of the operator.
type images struct {
	operator string
	redis    string
	valkey   string
	exporter string
}

func (i images) server(engine string) string {
	if engine == engineValkey {
		return i.valkey
	}
	return i.redis
}

// targetPending is the targetPrimary that says the primary failed and
// the operator has not named the next one yet. Every instance that sees
// it stops following the old primary.
const targetPending = "pending"

type Redis struct {
	APIVersion string      `json:"apiVersion,omitempty"`
	Kind       string      `json:"kind,omitempty"`
	Metadata   ObjectMeta  `json:"metadata"`
	Spec       RedisSpec   `json:"spec"`
	Status     RedisStatus `json:"status,omitempty"`
}

type RedisSpec struct {
	Engine    string `json:"engine,omitempty"`
	Image     string `json:"image,omitempty"`
	Instances int    `json:"instances,omitempty"`
	// Memory is the container's memory limit, as a Kubernetes quantity.
	Memory             string            `json:"memory,omitempty"`
	MaxmemoryPolicy    string            `json:"maxmemoryPolicy,omitempty"`
	Storage            *StorageSpec      `json:"storage,omitempty"`
	MinReplicasToWrite *int              `json:"minReplicasToWrite,omitempty"`
	CPU                string            `json:"cpu,omitempty"`
	NodeSelector       map[string]string `json:"nodeSelector,omitempty"`
	Tolerations        []map[string]any  `json:"tolerations,omitempty"`
	PriorityClassName  string            `json:"priorityClassName,omitempty"`
	Backup             *BackupStore      `json:"backup,omitempty"`
	Bootstrap          *Bootstrap        `json:"bootstrap,omitempty"`
	Replica            *ReplicaSpec      `json:"replica,omitempty"`
	Metrics            *MetricsSpec      `json:"metrics,omitempty"`
	Users              []RedisUser       `json:"users,omitempty"`
	TLS                *TLSSpec          `json:"tls,omitempty"`
}

type StorageSpec struct {
	Size             string `json:"size"`
	StorageClassName string `json:"storageClassName,omitempty"`
	// WhenScaled is what happens to the volume claim of an instance that
	// a scale-down removes: claimsRetain or claimsDelete.
	WhenScaled string `json:"whenScaled,omitempty"`
}

// The values of spec.storage.whenScaled, which are the StatefulSet's
// persistentVolumeClaimRetentionPolicy values.
const (
	claimsRetain = "Retain"
	claimsDelete = "Delete"
)

type RedisStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// TargetPrimary is the operator's decision: the instance that should
	// be primary, or "pending" while a failover chooses one.
	TargetPrimary string `json:"targetPrimary,omitempty"`
	// CurrentPrimary is the instance that holds the primary Lease. It is
	// empty until the first primary takes the Lease, which tells an
	// instance with no data that it may start the dataset.
	CurrentPrimary string `json:"currentPrimary,omitempty"`
	ReadyInstances int    `json:"readyInstances,omitempty"`
	// MinReplicasToWrite is the min-replicas-to-write the primary runs
	// with. The operator raises it toward the spec's only as far as
	// replicas have synced (reconcile_writes.go).
	MinReplicasToWrite *int             `json:"minReplicasToWrite,omitempty"`
	Instances          []InstanceStatus `json:"instances,omitempty"`
	// RetiredInstances lists the instances a scale-down removes or
	// removed while their volume claims stay (reconcile_retired.go).
	RetiredInstances []RetiredInstance `json:"retiredInstances,omitempty"`
	Switchover       *SwitchoverStatus `json:"switchover,omitempty"`
	Replica          *ReplicaStatus    `json:"replica,omitempty"`
	// Image is the image every instance runs, and Rollout a change to
	// another that is under way or failed.
	Image      string         `json:"image,omitempty"`
	Rollout    *RolloutStatus `json:"rollout,omitempty"`
	Conditions []Condition    `json:"conditions,omitempty"`
}

type InstanceStatus struct {
	Name  string `json:"name"`
	Role  string `json:"role"`
	Ready bool   `json:"ready"`
	// MinReplicasToWrite is the min-replicas-to-write the primary's
	// server runs with, from its report. It can trail
	// status.minReplicasToWrite by a step of the primary's manager.
	MinReplicasToWrite *int `json:"minReplicasToWrite,omitempty"`
}

// RetiredInstance is one instance that a scale-down removes while its
// claim stays. Its state is retiring while the StatefulSet still holds
// its ordinal, and gone once the operator has scaled the StatefulSet at
// or below it.
type RetiredInstance struct {
	Name  string `json:"name"`
	State string `json:"state"`
}

// The states of a RetiredInstance.
const (
	retiring = "Retiring"
	gone     = "Gone"
)

// SwitchoverStatus records a planned switchover while it runs.
type SwitchoverStatus struct {
	From      string `json:"from"`
	To        string `json:"to"`
	Reason    string `json:"reason"`
	StartedAt string `json:"startedAt"`
}

// The defaults, applied wherever the spec is read, so a spec that
// leaves a field out means the same thing to the operator and to the
// instance managers.

func (s RedisSpec) engine() string {
	if s.Engine == "" {
		return engineRedis
	}
	return s.Engine
}

func (s RedisSpec) image(defaults images) string {
	if s.Image != "" {
		return s.Image
	}
	return defaults.server(s.engine())
}

func (s RedisSpec) instances() int {
	if s.Instances < 1 {
		return 1
	}
	return s.Instances
}

func (s RedisSpec) memory() string {
	if s.Memory == "" {
		return "256Mi"
	}
	return s.Memory
}

func (s RedisSpec) maxmemoryPolicy() string {
	if s.MaxmemoryPolicy == "" {
		return "noeviction"
	}
	return s.MaxmemoryPolicy
}

func (s RedisSpec) minReplicasToWrite() int {
	if s.MinReplicasToWrite != nil {
		return *s.MinReplicasToWrite
	}
	if s.instances() > 1 {
		return 1
	}
	return 0
}

// minReplicasToWrite is the min-replicas-to-write the primary runs
// with: the operator's status.minReplicasToWrite once it wrote one, and
// the spec's before.
func (r Redis) minReplicasToWrite() int {
	if r.Status.MinReplicasToWrite != nil {
		return *r.Status.MinReplicasToWrite
	}
	return r.Spec.minReplicasToWrite()
}

func (s RedisSpec) persistent() bool {
	return s.Storage != nil && s.Storage.Size != ""
}

// whenScaled is the retention of the volume claim of an instance that a
// scale-down removes; children.go says why it is claimsRetain unless the
// spec says otherwise.
func (s RedisSpec) whenScaled() string {
	if s.Storage == nil || s.Storage.WhenScaled == "" {
		return claimsRetain
	}
	return s.Storage.WhenScaled
}

// maxmemoryShare is the part of the container's memory that the server
// may fill with data. A snapshot or a full resync forks the server, and
// every page that changes during the fork is copied, so the rest is
// headroom that keeps the kernel from killing the container.
const maxmemoryShare = 0.7

func (s RedisSpec) maxmemoryBytes() (int64, error) {
	limit, err := parseQuantity(s.memory())
	if err != nil {
		return 0, fmt.Errorf("spec.memory: %w", err)
	}
	return int64(float64(limit) * maxmemoryShare), nil
}

// parseQuantity reads a Kubernetes memory quantity, such as 512Mi or
// 1G, as bytes. It takes the binary and decimal suffixes, and no
// fractions, which the CRD's pattern also refuses.
func parseQuantity(quantity string) (int64, error) {
	suffixes := []struct {
		suffix string
		scale  int64
	}{
		{"Ki", 1 << 10}, {"Mi", 1 << 20}, {"Gi", 1 << 30}, {"Ti", 1 << 40},
		{"k", 1e3}, {"M", 1e6}, {"G", 1e9}, {"T", 1e12},
	}
	for _, s := range suffixes {
		if number, found := strings.CutSuffix(quantity, s.suffix); found {
			value, err := strconv.ParseInt(number, 10, 64)
			if err != nil || value <= 0 {
				return 0, fmt.Errorf("%q is not a whole number of %s", quantity, s.suffix)
			}
			return value * s.scale, nil
		}
	}
	value, err := strconv.ParseInt(quantity, 10, 64)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%q is not a memory quantity such as 512Mi", quantity)
	}
	return value, nil
}

// instanceName is the pod name of the instance with ordinal i, which
// the StatefulSet gives it.
func instanceName(redis string, i int) string { return fmt.Sprintf("%s-%d", redis, i) }

// The labels on every pod. clusterLabel selects a Redis's pods, and
// roleLabel, which the operator writes from the Lease, selects the
// primary or the replicas for the Services and the budgets.
const (
	clusterLabel = apiGroup + "/cluster"
	roleLabel    = apiGroup + "/role"
	rolePrimary  = "primary"
	roleReplica  = "replica"
)

// switchoverAnnotation is how an instance manager whose pod is being
// deleted asks the operator for a switchover. Its value is the time
// of the request.
const switchoverAnnotation = apiGroup + "/switchover-requested"

// primaryLeaseName is the Lease the primary's instance manager holds.
func primaryLeaseName(redis string) string { return redis + "-primary" }
