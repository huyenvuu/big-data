#!/usr/bin/env bash
# Sourced by k8s/cluster.sh and k8s/hdfs.sh: put a local Docker image into the containerd of kind nodes.
#
# Streamed (docker save | ctr import), as `kind load docker-image` does but without its temp file: that
# would put the whole image (aero-spark 2.3 GB, Hadoop 2.6 GB) on the host disk, the demo host's tightest
# resource. Layers a node already has are not stored twice.

# NODE IMAGE: the image's id on a node (its config digest); empty when the node does not have it
node_image() {
  docker exec "$1" crictl inspecti -o go-template --template '{{.status.id}}' "$2" 2>/dev/null || true
}

# IMAGE NODE...
load_image() {
  local image="$1" node platform=()
  shift
  # Only this machine's platform: a multi-platform image pulled here has no content for the others, and
  # saving all of them fails. Older Docker has no --platform; it saves the one platform it stores.
  if docker save --help 2>/dev/null | grep -q -- --platform; then
    platform=(--platform "$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')")
  fi
  for node in "$@"; do
    echo "loading $image into $node"
    docker save "${platform[@]}" "$image" |
      docker exec -i "$node" ctr --namespace=k8s.io images import --all-platforms --digests --snapshotter=overlayfs - >/dev/null
  done
}
