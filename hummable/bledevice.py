import logging
import asyncio
from bleak import BleakClient


class BLEDevice:
    CHARACTERISTICS = []
    FILTERS = []
    PAIRING_REQUIRED = True

    def __init__(self, device, loop, output_callback):
        self.device = device
        self.loop = loop
        self.output_callback = lambda data: output_callback(self.device, data)
        self.log = logging.getLogger(f"Device {device.name}")
        self.log.setLevel(logging.DEBUG)
        self.characteristics = []

    @classmethod
    def filter(cls, device):
        for f in cls.FILTERS:
            if "name" in f:
                # device.name is None when a device's advertisement doesn't
                # include a local name in that particular packet
                if device.name and device.name.startswith(f["name"]):
                    return True
            if "address" in f:
                if device.address.startswith(f["address"]):
                    return True
        return False

    def disconnect_callback(self, client):
        self.output_callback((None, "status", {"connected": 0}))
        self.log.info(f"Disconnected!")
        # Cancel characteristic tasks immediately. Otherwise, tasks that are
        # asleep between periodic reads (which can be up to an hour apart)
        # won't notice the disconnect until they wake up and try to use the
        # dead client - an operation that can hang rather than raise on the
        # BlueZ backend. That would keep run() (and this device's slot in
        # the scanner) alive long after the link is gone, blocking any
        # reconnection attempt.
        for c in self.characteristics:
            c.task.cancel()

    async def run(self):
        self.log.info("Starting...")
        self.characteristics = []
        try:

            # Connect using the BLEDevice found by our own scanner rather
            # than its address, so bleak doesn't run its own independent
            # discovery scan internally - which would compete with our
            # scanner for the adapter and is called out in bleak's own docs
            # as problematic when connecting to multiple devices.
            async with BleakClient(
                self.device,
                disconnected_callback=self.disconnect_callback,
            ) as client:
                # read device name
                # name = await client.read_gatt_char("00002a00-0000-1000-8000-00805f9b34fb")
                # self.log.debug(f"Device name: {name.decode('utf-8')}")

                if self.PAIRING_REQUIRED:
                    res = await client.pair(protection_level=3)
                    self.log.debug(f"Pairing result: {res!r}")

                if not client.is_connected:
                    self.log.warning("Not connected, exiting")
                    return

                self.output_callback((None, "status", {"connected": 1}))

                # read characteristics
                for service in client.services:
                    self.log.debug(f"Service: {service.uuid}")
                    for characteristic in service.characteristics:
                        self.log.debug(f"  Characteristic: {characteristic.uuid}")

                        # list if readable/writeable/etc.
                        self.log.debug("    " + str(characteristic.properties))

                        # check if there exists a characteristic in the device configuration
                        for c in self.CHARACTERISTICS:
                            if c.UUID == characteristic.uuid:
                                # create characteristic
                                self.characteristics.append(
                                    c(client, self.log, self.output_callback)
                                )
                                break

                # wait for all tasks of all characteristics to finish
                await asyncio.gather(
                    *[c.task for c in self.characteristics], return_exceptions=True
                )
        except asyncio.CancelledError:
            self.log.info("Cancelled")
        except Exception as e:
            self.log.warning(f"Connection attempt failed: {e!r}")
        finally:
            for c in self.characteristics:
                c.task.cancel()
            self.output_callback((None, "status", {"connected": 0}))
