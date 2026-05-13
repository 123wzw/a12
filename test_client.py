import asyncio
import sys
from fix_trading_server import FIXParser, FIXMessageBuffer


async def test_client(name: str, host: str = '127.0.0.1', port: int = 8888):
    reader, writer = await asyncio.open_connection(host, port)
    buffer = FIXMessageBuffer()
    print(f"{name} 连接到服务器")
    
    logon_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'A',
        '49': name,
        '56': 'TRADING_ENGINE',
        '34': '1',
        '52': '20240101-12:00:00',
        '98': '0',
        '108': '30'
    })
    writer.write(logon_msg.encode('utf-8'))
    await writer.drain()
    print(f"{name} 发送登录消息")
    
    data = await reader.read(1024)
    buffer.feed_data(data.decode('utf-8'))
    response = buffer.get_next_message()
    if response:
        print(f"{name} 收到: {response.replace(FIXParser.SOH, '|')}")
    
    await asyncio.sleep(0.5)
    return reader, writer, buffer


async def buyer_client():
    reader, writer, buffer = await test_client("BUYER1")
    
    order1 = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'D',
        '49': 'BUYER1',
        '56': 'TRADING_ENGINE',
        '11': 'ORDER001',
        '55': 'AAPL',
        '54': '1',
        '44': '150.00',
        '38': '100',
        '34': '2',
        '52': '20240101-12:00:01',
        '60': '20240101-12:00:01'
    })
    writer.write(order1.encode('utf-8'))
    await writer.drain()
    print("BUYER1 发送买单: AAPL 150.00 x 100")
    
    try:
        start_time = asyncio.get_event_loop().time()
        while asyncio.get_event_loop().time() - start_time < 3.0:
            data = await asyncio.wait_for(reader.read(4096), timeout=1.0)
            if not data:
                break
            buffer.feed_data(data.decode('utf-8'))
            
            while True:
                msg = buffer.get_next_message()
                if msg is None:
                    break
                print(f"BUYER1 收到: {msg.replace(FIXParser.SOH, '|')}")
    except asyncio.TimeoutError:
        print("BUYER1 等待超时")
    finally:
        writer.close()
        await writer.wait_closed()


async def seller_client():
    reader, writer, buffer = await test_client("SELLER1")
    
    await asyncio.sleep(1)
    
    order1 = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'D',
        '49': 'SELLER1',
        '56': 'TRADING_ENGINE',
        '11': 'ORDER002',
        '55': 'AAPL',
        '54': '2',
        '44': '150.00',
        '38': '100',
        '34': '2',
        '52': '20240101-12:00:02',
        '60': '20240101-12:00:02'
    })
    writer.write(order1.encode('utf-8'))
    await writer.drain()
    print("SELLER1 发送卖单: AAPL 150.00 x 100")
    
    try:
        start_time = asyncio.get_event_loop().time()
        while asyncio.get_event_loop().time() - start_time < 3.0:
            data = await asyncio.wait_for(reader.read(4096), timeout=1.0)
            if not data:
                break
            buffer.feed_data(data.decode('utf-8'))
            
            while True:
                msg = buffer.get_next_message()
                if msg is None:
                    break
                print(f"SELLER1 收到: {msg.replace(FIXParser.SOH, '|')}")
    except asyncio.TimeoutError:
        print("SELLER1 等待超时")
    finally:
        writer.close()
        await writer.wait_closed()


async def main():
    print("=== 测试场景: 买方先下单，卖方后下单（价格匹配） ===")
    await asyncio.gather(
        buyer_client(),
        seller_client()
    )
    print("\n测试完成!")


if __name__ == '__main__':
    asyncio.run(main())
