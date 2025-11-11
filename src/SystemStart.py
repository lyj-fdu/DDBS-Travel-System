import time

from client.System import System


if __name__ == "__main__":
    system = System()
    try:
        system.startAll()
        system.waitAllAlive()
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        system.stopAll()

