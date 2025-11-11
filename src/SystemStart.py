import time

from client.System import System


if __name__ == "__main__":
    system = System()
    try:
        with system as sys:
            while True:
                time.sleep(10)
    except KeyboardInterrupt:
        pass
