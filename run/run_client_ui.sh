source .env

for p in $UI_PORT; do
    [ -n "$p" ] && kill -9 $(lsof -ti tcp:$p) 2>/dev/null
done

python src/ClientUI.py
