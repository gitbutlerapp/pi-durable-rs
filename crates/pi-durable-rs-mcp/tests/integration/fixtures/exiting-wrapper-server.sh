# Starts a helper with pipes of its own (none of the server's), then exits while the helper keeps running.
sleep 3600 </dev/null >/dev/null 2>&1 &
echo "helper $!" >&2
sleep 0.05
exit 0
