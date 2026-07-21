import asyncio
from concurrent.futures import CancelledError

# Bounds GATT read/notify D-Bus calls. On the BlueZ backend, an operation on
# a connection that has already died silently can hang instead of raising,
# so every I/O call below is wrapped in asyncio.wait_for() with this timeout.
GATT_OPERATION_TIMEOUT = 30


class Characteristic:
    UUID = ""

    def __init__(self, client, log, output_callback):
        self.client = client
        # create sub-logger for this characteristic
        self.log = log.getChild(self.UUID)
        self.output_callback = output_callback

    def parse(self, data):
        # publish data as hex bytes
        yield (None, self.UUID, {"raw": " ".join(f"{b:02x}" for b in data)})


class ReadPeriodicCharacteristic(Characteristic):
    PERIOD = 10

    def __init__(self, client, log, output_callback):
        super().__init__(client, log, output_callback)
        # create periodic task to read characteristic
        self.task = asyncio.create_task(self.read_periodically())

    async def read_periodically(self):
        self.log.debug(f"Starting periodic read of {self.UUID}")
        try:
            while True:
                # read characteristic
                data = await asyncio.wait_for(
                    self.client.read_gatt_char(self.UUID), GATT_OPERATION_TIMEOUT
                )
                self.log.debug(
                    f"Read {self.UUID}: {' '.join(f'{b:02x}' for b in data)}"
                )

                parsed = self.parse(data)

                for frame in parsed:
                    self.log.debug(f"Parsed frame: {frame}")
                    self.output_callback(frame)

                # wait for 5 seconds
                await asyncio.sleep(self.PERIOD)

        except CancelledError:
            self.log.debug("Task cancelled")

        except Exception as e:
            self.log.exception("Error reading characteristic")
            raise


class NotifiedCharacteristic(Characteristic):
    def __init__(self, client, log, output_callback):
        super().__init__(client, log, output_callback)

        # create task to handle notifications
        self.task = asyncio.create_task(self.handle_notifications())

    async def handle_notifications(self):
        self.log.debug(f"Subscribing to notifications of {self.UUID}")
        # subscribe to notifications
        try:
            await asyncio.wait_for(
                self.client.start_notify(self.UUID, self.notify_callback),
                GATT_OPERATION_TIMEOUT,
            )
        except Exception as e:
            self.log.exception("Error subscribing to notifications")
            return

        try:
            while True:
                await asyncio.sleep(1.0)
        except CancelledError:
            self.log.debug("Task cancelled")
            try:
                await asyncio.wait_for(
                    self.client.stop_notify(self.UUID), GATT_OPERATION_TIMEOUT
                )
            except Exception:
                self.log.exception("Error unsubscribing from notifications")

    async def notify_callback(self, sender, data):
        self.log.debug(f"Received notification from {sender}: {data}")

        parsed = self.parse(data)

        for frame in parsed:
            self.log.debug(f"Parsed frame: {frame}")
            self.output_callback(frame)
