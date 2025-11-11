source .env

# python src/SystemTester.py tests/AddChange
# python src/SystemTester.py tests/AddCommitDeleteCommit
# python src/SystemTester.py tests/AddDelete
# python src/SystemTester.py tests/Atomicity
# python src/SystemTester.py tests/BadXid
# python src/SystemTester.py tests/Consistency
# python src/SystemTester.py tests/DataAdd
# python src/SystemTester.py tests/DataAddAbort
# python src/SystemTester.py tests/DataAddCommit
# python src/SystemTester.py tests/DataAddCommitReserve
# python src/SystemTester.py tests/DieAll
# python src/SystemTester.py tests/DieRM
python src/SystemTester.py tests/DieRMAfterEnlist
python src/SystemTester.py tests/DieRMAfterPrepare
python src/SystemTester.py tests/DieRMBeforeAbort
python src/SystemTester.py tests/DieRMBeforeCommit
python src/SystemTester.py tests/DieRMBeforePrepare
python src/SystemTester.py tests/DieTM
python src/SystemTester.py tests/DieTMAfterCommit
python src/SystemTester.py tests/DieTMBeforeCommit
python src/SystemTester.py tests/DieWC
python src/SystemTester.py tests/Durability
python src/SystemTester.py tests/Isolation
python src/SystemTester.py tests/Lconc
python src/SystemTester.py tests/Ldeadlock
python src/SystemTester.py tests/Liti1
python src/SystemTester.py tests/Liti2
python src/SystemTester.py tests/Liti3
python src/SystemTester.py tests/QueryforAdd
python src/SystemTester.py tests/QueryforBill
python src/SystemTester.py tests/QueryforDataAddAbort
python src/SystemTester.py tests/QueryforDataAddCommit
python src/SystemTester.py tests/Sitiabt
python src/SystemTester.py tests/Siticmt
python src/SystemTester.py tests/Sitifail
python src/SystemTester.py tests/Start
python src/SystemTester.py tests/StartAbort
python src/SystemTester.py tests/StartCommit
python src/SystemTester.py tests/Unlock
