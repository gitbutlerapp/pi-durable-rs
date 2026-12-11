# Starts a helper with pipes of its own, then keeps running.
sleep 3600 </dev/null >/dev/null 2>&1 &
echo "helper $!" >&2
while :; do
	sleep 1
done
