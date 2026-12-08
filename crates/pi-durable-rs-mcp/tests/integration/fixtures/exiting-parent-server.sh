# Starts a helper that inherits stdout and stderr, then exits while the helper keeps running.
sleep 3600 </dev/null &
echo "helper $!" >&2
exit 0
