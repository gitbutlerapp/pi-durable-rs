# A launcher that hands its stdout and stderr to a helper outside its process group, then exits when stdin closes.
# With job control on, the background helper gets a process group of its own.
set -m
sleep 3600 </dev/null &
echo "helper $!" >&2
while IFS= read -r line; do :; done
exit 0
