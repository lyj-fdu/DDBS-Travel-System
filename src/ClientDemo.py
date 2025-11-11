from client.Client import Client


if __name__ == "__main__":
    client = Client()
    try:
        client.start()
        print("Started xid =", client.xid)
        client.addFlight("CA100", 10, 1000)
        client.newCustomer("Alice")
        client.reserveFlight("Alice", "CA100")
        bill = client.queryCustomerBill("Alice")
        print(f"Alice total bill = {bill}")
        client.commit()
    except Exception as e: # 会自动调用abort
        print(f"Transaction failed: {e}")
