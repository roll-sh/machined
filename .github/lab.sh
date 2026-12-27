#!/bin/bash
# gVisor's application memory in 4 KiB pages (Ubuntu's defaults) against 2 MiB ones.
set -uo pipefail
V=20261116.0
L=/lab; mkdir -p $L/b/rootfs; cd $L
curl -sSfLO https://storage.googleapis.com/gvisor/releases/release/$V/x86_64/gvisor.tar.zstd
curl -sSfL https://storage.googleapis.com/gvisor/releases/release/$V/x86_64/gvisor.tar.zstd.sha512 | sed 's# .*#  gvisor.tar.zstd#' | sha512sum -c - || exit 1
mkdir g && tar --zstd -xf gvisor.tar.zstd -C g; R=$(find g -name runsc -type f | head -1); D=$(cd $(dirname $R) && pwd); export PATH=$D:$PATH; chmod +x $D/* ; runsc --version | head -1
uname -r; nproc; free -m | sed -n 2p
T=/sys/kernel/mm/transparent_hugepage; echo "default: enabled $(cat $T/enabled) shmem $(cat $T/shmem_enabled) defrag $(cat $T/defrag)"
c=$(docker create node:22); docker export $c | tar -x -C b/rootfs; docker rm $c >/dev/null
cat > b/rootfs/touch.c <<'C'
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec/1e9;}
int main(int c,char**v){size_t mb=atoi(v[2]),n=mb<<20;
 if(!strcmp(v[1],"touch")){for(int r=0;r<3;r++){char*p=mmap(0,n,3,MAP_PRIVATE|MAP_ANONYMOUS,-1,0);double a=now();for(size_t i=0;i<n;i+=4096)p[i]=1;double b=now();for(size_t i=0;i<n;i+=4096)p[i]=2;double e=now();printf("first %.2f us/page  again %.3f us/page\n",(b-a)*1e6/(n/4096),(e-b)*1e6/(n/4096));munmap(p,n);}}
 else if(!strcmp(v[1],"cycle")){char*p=mmap(0,n,3,MAP_PRIVATE|MAP_ANONYMOUS,-1,0);unsigned s=1;for(size_t i=0;i<n;i+=8)*(unsigned*)(p+i)=(i&2048)?rand_r(&s):7;double a=now();for(int r=0;r<3;r++)for(size_t i=0;i<n;i+=4096)p[i+64]++;printf("cycle %.2f s\n",now()-a);}
 else if(!strcmp(v[1],"hold")){/* one page in 16 */char*p=mmap(0,n,3,MAP_PRIVATE|MAP_ANONYMOUS,-1,0);for(size_t i=0;i<n;i+=65536)p[i]=1;pause();}
}
C
cat > b/rootfs/t.cc <<'C'
#include <regex>
#include <map>
#include <iostream>
#include <algorithm>
#include <functional>
#include <future>
template<int N> struct A{ std::map<int,std::string> m; std::string f(){ std::regex r("a+"+std::to_string(N)); return std::regex_replace(m[N],r,"b")+A<N-1>().f(); } };
template<> struct A<0>{ std::string f(){return "";} };
int main(){ std::cout<<A<150>().f(); }
C
cat > b/rootfs/heap.js <<'C'
const a=[];for(let i=0;i<400000;i++)a.push({i,s:'x'+i,b:[i,i+1]});setInterval(()=>{a[Math.random()*a.length|0].i++},1000);
C
gcc -O2 -static -o b/rootfs/touch b/rootfs/touch.c || docker run --rm -v $L/b/rootfs:/w gcc:14 gcc -O2 -static -o /w/touch /w/touch.c
( cd b && runsc spec && jq '.process.args=["sleep","infinity"]|.process.terminal=false|.root.readonly=false|.linux.cgroupsPath="/lab-box"|.linux.resources.memory={limit:8589934592}' config.json > c2 && mv c2 config.json )
fallocate -l 6G /swap2 && chmod 600 /swap2 && mkswap -q /swap2; swapoff -a; swapon /swap2
echo zstd > /sys/module/zswap/parameters/compressor; echo Y > /sys/module/zswap/parameters/enabled; echo 20 > /sys/module/zswap/parameters/max_pool_percent
CG=/sys/fs/cgroup/lab-box
F="--root=$L/run --platform=systrap --network=none --overlay2=root:dir=$L/ov"
mkdir -p ov
up(){ rm -rf ov/*; runsc $F --debug --debug-log=$L/log/ run --detach --bundle=$L/b box </dev/null >$L/up.txt 2>&1 || { echo "START FAILED"; tail -5 $L/up.txt; grep -rhE "^[EFW]" log | tail -8; exit 1; }; sleep 2; grep -rhoE '(Enabling|Disabling) application huge pages.*' log | tail -1; rm -rf log; }
down(){ runsc $F kill box KILL >/dev/null 2>&1; sleep 1; runsc $F delete --force box >/dev/null 2>&1; pkill -x spin; sleep 1; }
x(){ runsc $F exec box "$@"; }
cpu(){ awk '/^usage_usec/{print $2/1e6}' $CG/cpu.stat; }
mem(){ awk '{printf "%d MB ",$1/1048576}' $CG/memory.current; awk '/^shmem_thp|^anon_thp|^shmem /{printf "%s %d MB  ",$1,$2/1048576}' $CG/memory.stat; echo; }
round(){ # shmem defrag
 echo "######## shmem=$1 defrag=$2"; echo $1 > $T/shmem_enabled; echo $2 > $T/defrag; sync; echo 3 > /proc/sys/vm/drop_caches; echo 1 > /proc/sys/vm/compact_memory
 up; echo -n "fresh: "; mem
 echo "- touch 1 GB"; a=$(cpu); x /touch touch 1024; echo "  cpu $(echo "$(cpu)-$a"|bc) s"
 echo "- touch 1 GB, all processors busy outside"; for i in $(seq $(( $(nproc)*2 ))); do (exec -a spin perl -e 'alarm 600; 1 while 1') & done; x /touch touch 1024; pkill -f "^spin"; wait 2>/dev/null
 ls -d $CG || { echo "no cgroup:"; find /sys/fs/cgroup -name "*lab*"; exit 1; }
 for r in 1 2; do a=$(cpu); s=$(date +%s.%N); x sh -c 'for i in 1 2 3 4; do g++ -O1 -c /t.cc -o /tmp/$i.o & done; wait'; echo "- 4 C++ compiles: $(echo "$(date +%s.%N)-$s"|bc) s, cpu $(echo "$(cpu)-$a"|bc) s"; done
 a=$(cpu); s=$(date +%s.%N); x sh -c 'i=0; while [ $i -lt 400 ]; do /bin/true; python3 -c pass; i=$((i+1)); done'; echo "- 800 small processes: $(echo "$(date +%s.%N)-$s"|bc) s, cpu $(echo "$(cpu)-$a"|bc) s"
 echo -n "after work: "; mem; sleep 20; echo -n "20 s later: "; mem
 down; up >/dev/null; for i in 1 2 3 4 5 6 7 8; do x sh -c 'node /heap.js >/dev/null 2>&1 &' ; done; for i in $(seq 40); do x sh -c 'sleep 1000 >/dev/null 2>&1 &'; done; sleep 15; echo -n "8 node + 40 sleep, idle: "; mem
 for z in "" "--exclude-committed-zero-pages"; do rm -rf img; mkdir img; s=$(date +%s.%N); runsc $F checkpoint --image-path=$L/img --compression=none --leave-running $z box 2>&1 | tail -2; echo "- save${z:+ without zeros}: $(echo "$(date +%s.%N)-$s"|bc) s, $(du -sm img|cut -f1) MB"; done
 echo -n "after save: "; mem
 down; up >/dev/null; x sh -c '/touch hold 2048 >/dev/null 2>&1 &'; sleep 8; echo -n "worst case, 1 page in 16 of 2 GB (128 MB real): "; mem
 down; up >/dev/null; echo $((1536*1048576)) > $CG/memory.max; echo $((1382*1048576)) > $CG/memory.high; echo "- 2 GB of data in 1.5 GB (swaps):"; timeout 300 runsc $F exec box /touch cycle 2048 || echo "failed or over 300 s"; echo -n "  "; mem; awk '{printf "  swap %d MB\n",$1/1048576}' $CG/memory.swap.current; grep -E '^(oom_kill|high|max) ' $CG/memory.events | tr '\n' ' '; echo
 down
}
round never madvise
round advise defer
round never madvise
round advise defer
