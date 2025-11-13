source .env

for p in $WC_PORT $TM_PORT $RM_FLIGHTS_PORT $RM_HOTELS_PORT $RM_CARS_PORT $RM_RESERVATIONS_PORT; do
    [ -n "$p" ] && kill -9 $(lsof -ti tcp:$p) 2>/dev/null
done

python src/SystemTester.py tests
