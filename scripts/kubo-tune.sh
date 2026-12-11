#!/bin/sh
# 给外部独立部署的 Kubo 写入预热/网关调优配置。写进 $IPFS_PATH/config，持久化；重启 daemon 后生效。
# 幂等，可重复执行。用法：
#   宿主机：  IPFS_PATH=/path/to/repo sh scripts/kubo-tune.sh
#   容器内：  docker exec -i <kubo-container> sh < scripts/kubo-tune.sh
set -eu
IPFS="${IPFS_BIN:-ipfs}"

# 加速 provider 查找：冷启动未命中的大头
$IPFS config --json Routing.AcceleratedDHTClient true
# bitswap 向邻居要不到时，立即查 DHT/delegated routing（默认等 1s）
$IPFS config --json Internal.Bitswap.ProviderSearchDelay '"0s"'
# 本地 block 存在性走内存：bloom filter 128MiB 负责"肯定没有"，2Q 缓存 1M 条（约 200MB）负责热 CID 的 Has/GetSize
$IPFS config --json Datastore.BloomFilterSize 134217728
$IPFS config --json Datastore.BlockKeyCacheSize 1048576
# 连接数：高并发下避免连接被剪后反复重连
$IPFS config --json Swarm.ConnMgr '{"Type":"basic","LowWater":600,"HighWater":2000,"GracePeriod":"20s"}'
# 未命中时最多等 10s 拿到首字节，避免卡死请求占住连接（默认 30s）
$IPFS config --json Gateway.RetrievalTimeout '"10s"'

echo "kubo tuning written; restart the daemon to apply"
