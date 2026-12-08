# Answers initialize, starts a grandchild that outlives stdin, and ignores stdin EOF and SIGTERM. Both inherit the
# ignored SIGTERM.
trap '' TERM
sleep 3600 </dev/null >/dev/null 2>&1 &
echo "grandchild $!" >&2
while IFS= read -r line; do
	case $line in
	*'"method":"initialize"'*)
		id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
		printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"stubborn-fixture","version":"1.0.0"}}}\n' "$id"
		;;
	esac
done
while :; do
	sleep 1
done
