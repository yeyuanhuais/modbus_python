import time
import threading

from pymodbus.server import StartTcpServer
from pymodbus.datastore import (
    ModbusDeviceContext,
    ModbusServerContext,
    ModbusSequentialDataBlock,
)

UNIT_ID = 5
PORT = 505

device = ModbusDeviceContext(
    di=ModbusSequentialDataBlock(0, [0] * 200),
    co=ModbusSequentialDataBlock(0, [0] * 200),
    ir=ModbusSequentialDataBlock(0, [0] * 200),
    hr=ModbusSequentialDataBlock(0, [0] * 200),
)
context = ModbusServerContext(devices={UNIT_ID: device}, single=False)

def update_values():
    count = 0
    while True:
        # Holding Register (fc=3)
        context[UNIT_ID].setValues(3, 0, [count, count + 10, count + 20, count + 30])

        # Coil (fc=1)
        context[UNIT_ID].setValues(1, 0, [count % 2, (count + 1) % 2, 1, 0])

        print("tick:", count)
        count += 1
        time.sleep(1)

if __name__ == "__main__":
    threading.Thread(target=update_values, daemon=True).start()

    # 注意：这里不要放进 asyncio.run 里，直接调用即可
    StartTcpServer(context=context, address=("0.0.0.0", PORT))
