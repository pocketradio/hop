param(
  [ValidateSet('pod-kill', 'node-loss', 'redis-restart', 'nats-restart', 'parser-failure', 'network-delay')]
  [string]$Scenario,
  [string]$Namespace = 'hop'
)

$ErrorActionPreference = 'Stop'

switch ($Scenario) {
  'pod-kill' {
    kubectl delete pod -n $Namespace -l app=hop --field-selector=status.phase=Running --wait=false
  }
  'node-loss' {
    $node = kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o jsonpath='{.items[0].metadata.name}'
    kubectl cordon $node
    kubectl drain $node --ignore-daemonsets --delete-emptydir-data --force --grace-period=0
  }
  'redis-restart' {
    kubectl rollout restart deployment/redis -n $Namespace
  }
  'nats-restart' {
    kubectl rollout restart deployment/nats -n $Namespace
  }
  'parser-failure' {
    $pod = kubectl get pod -n $Namespace -l app=hop -o jsonpath='{.items[0].metadata.name}'
    kubectl exec -n $Namespace $pod -- kill -STOP 1
    kubectl delete pod -n $Namespace $pod --wait=false
  }
  'network-delay' {
    $pod = kubectl get pod -n $Namespace -l app=hop -o jsonpath='{.items[0].metadata.name}'
    kubectl exec -n $Namespace $pod -- sh -c 'command -v tc >/dev/null || exit 1; tc qdisc add dev eth0 root netem delay 250ms'
  }
}
