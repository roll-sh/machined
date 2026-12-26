#!/usr/bin/env bash
# The guard against a real machined, in Docker: machined is stopped (SIGSTOP), as a hang would
# leave it; the guard says so, sends the log to a control plane, and ends it, so systemd would
# start it again. Then a guard whose own drive stops taking writes, with whoever reads its log
# stopped too: it still says so to the control plane, with what waits on that drive. Never with a
# reboot: that would be Docker's own machine. In between, a machined whose log nobody takes goes
# on all the same. Eight minutes.
set -euo pipefail
if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  exec docker run --rm --privileged -v "$PWD":/src -v machined-e2e-target:/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry -e CARGO_TARGET_DIR=/target -w /src \
    machined-e2e bash scripts/e2e-guard.sh inside
fi
cargo build --bin machined
cargo test -p machined --lib child::
apt-get install -y -qq --no-install-recommends python3 >/dev/null 2>&1 \
  || { apt-get update -qq; apt-get install -y -qq --no-install-recommends python3 >/dev/null; }
work=$(mktemp -d)
# A journal of two lines, then nothing after its last cursor.
cat > /usr/local/bin/journalctl <<'J'
#!/bin/sh
case "$*" in *--after-cursor=c2*) exit 0 ;; esac
echo '{"__CURSOR":"c1","__REALTIME_TIMESTAMP":"1766645684000000","_TRANSPORT":"kernel","PRIORITY":"3","MESSAGE":"INFO: task txg_sync blocked"}'
echo '{"__CURSOR":"c2","__REALTIME_TIMESTAMP":"1766645685000000","_SYSTEMD_UNIT":"machined.service","PRIORITY":"6","MESSAGE":"going on"}'
J
chmod +x /usr/local/bin/journalctl
cat > "$work/cp.py" <<'P'
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["content-length"]))
        open(sys.argv[1], "ab").write(self.path.encode() + b" " + self.headers["authorization"].encode() + b" " + body + b"\n")
        self.send_response(204); self.end_headers()
    def do_GET(self):
        open(sys.argv[1] + ".asked", "ab").write(self.path.encode() + b"\n")
        self.send_response(503); self.end_headers()
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", 8099), H).serve_forever()
P
python3 "$work/cp.py" "$work/logs" & 
echo '{"host_id":"h_e2e","host_token":"mh_e2e"}' > "$work/host.json"
mkdir -p "$work/state" "$work/data"
/target/debug/machined run --control-plane http://127.0.0.1:8099 --state-dir "$work/state" \
  --data-dir "$work/data" --host-file "$work/host.json" --pulse "$work/pulse" --runtime fake \
  > "$work/machined.log" 2>&1 &
machined=$!
for _ in $(seq 30); do [[ -s "$work/pulse" ]] && break; sleep 1; done
[[ -s "$work/pulse" ]] || { cat "$work/machined.log"; echo "no pulse"; exit 1; }
/target/debug/machined guard --control-plane http://127.0.0.1:8099 --host-file "$work/host.json" \
  --dir "$work/guard" --pulse "$work/pulse" --no-reboot --every-secs 1 > "$work/guard.log" 2>&1 &
sleep 15
kill -0 $machined || { echo "the guard ended a machined that moves"; exit 1; }
grep -q "txg_sync" "$work/logs" && grep -q "Bearer mh_e2e" "$work/logs" || { echo "no log came"; exit 1; }
[[ $(grep -c txg_sync "$work/logs") -eq 1 ]] || { echo "the log came twice"; exit 1; }
kill -STOP $machined
started=$SECONDS
while kill -0 $machined 2>/dev/null; do
  [[ $((SECONDS - started)) -gt 180 ]] && { cat "$work/guard.log"; echo "never ended"; exit 1; }
  sleep 1
done
echo "ended after $((SECONDS - started)) s"
cat "$work/pulse"; echo; sed 's/\x1b\[[0-9;]*m//g' "$work/guard.log" | cut -c1-220 | sed -n 1,40p

echo "== nobody takes machined's log"
mkfifo "$work/mute"
sleep 1000 < "$work/mute" & mute=$!
# Full from the start, as the journal's socket is a few minutes after the journal stopped.
head -c 65536 /dev/zero > "$work/mute"
mkdir -p "$work/state2" "$work/data2"
/target/debug/machined run --control-plane http://127.0.0.1:8099 --state-dir "$work/state2" \
  --data-dir "$work/data2" --host-file "$work/host.json" --pulse "$work/pulse2" --runtime fake \
  2> "$work/mute" & muted=$!
asked=$(wc -l < "$work/logs.asked")
sleep 60
now=$(wc -l < "$work/logs.asked")
kill $muted $mute 2>/dev/null || true
echo "it asked for its link $((now - asked)) times in a minute"
[[ $((now - asked)) -gt 1 ]] || { echo "machined stands still when nobody takes its log"; exit 1; }

echo "== the guard's own drive stops"
command -v dmsetup >/dev/null || apt-get install -y -qq --no-install-recommends dmsetup e2fsprogs >/dev/null
truncate -s 64M "$work/drive.img"
loop=$(losetup -f --show "$work/drive.img")
name=e2e-guard-drive
dmsetup create --noudevrules --noudevsync $name --table "0 $(blockdev --getsz "$loop") linear $loop 0"
dmsetup mknodes $name
mkfs.ext4 -q "/dev/mapper/$name"
mkdir -p "$work/drive" && mount "/dev/mapper/$name" "$work/drive"
undo() {
  dmsetup resume --noudevrules --noudevsync $name || true
  kill "${guard:-}" "${reader:-}" 2>/dev/null || true
  umount -l "$work/drive" || true
  dmsetup remove -f $name || true
  losetup -d "$loop" || true
}
trap undo EXIT
: > "$work/logs"
mkfifo "$work/says"
# A reader that takes nothing, as a journal on that drive.
sleep 1000 < "$work/says" & reader=$!
/target/debug/machined guard --control-plane http://127.0.0.1:8099 --host-file "$work/host.json" \
  --dir "$work/drive/guard" --pulse "$work/no-pulse" --no-reboot --every-secs 1 2> "$work/says" & guard=$!
sleep 12
dmsetup suspend --noudevsync --nolockfs $name
started=$SECONDS
until grep -q "own drive takes no writes" "$work/logs" && grep -q "blocked (" "$work/logs"; do
  [[ $((SECONDS - started)) -gt 260 ]] && { cut -c1-2000 "$work/logs"; echo "the guard said nothing"; exit 1; }
  sleep 1
done
echo "said so after $((SECONDS - started)) s, with:"
grep -o '"text":"[0-9]* blocked ([^"]*"' "$work/logs" | cut -c1-240 | sed -n 1,8p
kill -0 $guard || { echo "the guard ended"; exit 1; }
echo "e2e-guard: PASS"
