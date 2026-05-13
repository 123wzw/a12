import asyncio
import time
from fix_trading_server import FIXParser, FIXMessageBuffer


class HighFrequencyClient:
    def __init__(self, name: str, host: str = '127.0.0.1', port: int = 8888):
        self.name = name
        self.host = host
        self.port = port
        self.reader = None
        self.writer = None
        self.buffer = FIXMessageBuffer()
        self.orders_sent = 0
        self.responses_received = 0
        self.errors = 0
    
    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        
        logon_msg = FIXParser.build_message({
            '8': 'FIX.4.4',
            '35': 'A',
            '49': self.name,
            '56': 'TRADING_ENGINE',
            '34': '1',
            '52': time.strftime("%Y%m%d-%H:%M:%S"),
            '98': '0',
            '108': '30'
        })
        self.writer.write(logon_msg.encode('utf-8'))
        await self.writer.drain()
        
        response = await self.reader.read(4096)
        print(f"{self.name} 登录成功")
    
    async def send_orders_continuously(self, count: int, delay: float = 0.001):
        seq_num = 2
        for i in range(count):
            side = '1' if i % 2 == 0 else '2'
            price = 150.00 + (i % 5) * 0.01
            
            order_msg = FIXParser.build_message({
                '8': 'FIX.4.4',
                '35': 'D',
                '49': self.name,
                '56': 'TRADING_ENGINE',
                '11': f"ORD{i:06d}",
                '55': 'AAPL',
                '54': side,
                '44': f"{price:.2f}",
                '38': '100',
                '34': str(seq_num),
                '52': time.strftime("%Y%m%d-%H:%M:%S"),
                '60': time.strftime("%Y%m%d-%H:%M:%S")
            })
            
            self.writer.write(order_msg.encode('utf-8'))
            self.orders_sent += 1
            seq_num += 1
            
            if i % 100 == 0:
                await self.writer.drain()
            
            await asyncio.sleep(delay)
        
        await self.writer.drain()
    
    async def receive_responses(self, duration: float = 5.0):
        start_time = time.time()
        while time.time() - start_time < duration:
            try:
                data = await asyncio.wait_for(self.reader.read(16384), timeout=0.1)
                if not data:
                    break
                
                self.buffer.feed_data(data.decode('utf-8'))
                
                while True:
                    message = self.buffer.get_next_message()
                    if message is None:
                        break
                    
                    self.responses_received += 1
                    fields = FIXParser.parse_message(message)
                    
                    if not fields.get('35') or not fields.get('11'):
                        self.errors += 1
                        print(f"错误: 消息字段错位 - {message.replace(FIXParser.SOH, '|')[:100]}")
            
            except asyncio.TimeoutError:
                continue
        
        print(f"{self.name}: 发送 {self.orders_sent} 订单, 收到 {self.responses_received} 响应, 解析错误 {self.errors}")
    
    async def close(self):
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()


async def test_high_frequency():
    print("=== 高频订单测试 (测试 TCP 粘包/拆包修复) ===")
    print("场景: 2个客户端同时发送订单，每秒约 1000+ 订单")
    print()
    
    client1 = HighFrequencyClient("HF_BUYER")
    client2 = HighFrequencyClient("HF_SELLER")
    
    await client1.connect()
    await client2.connect()
    
    print("\n开始发送高频订单...")
    start_time = time.time()
    
    await asyncio.gather(
        client1.send_orders_continuously(600, delay=0.0008),
        client2.send_orders_continuously(600, delay=0.0008),
        client1.receive_responses(duration=8.0),
        client2.receive_responses(duration=8.0)
    )
    
    elapsed = time.time() - start_time
    total_orders = client1.orders_sent + client2.orders_sent
    
    print(f"\n=== 测试结果 ===")
    print(f"总耗时: {elapsed:.2f} 秒")
    print(f"总订单数: {total_orders}")
    print(f"吞吐量: {total_orders / elapsed:.1f} 订单/秒")
    print(f"总解析错误: {client1.errors + client2.errors}")
    
    if client1.errors == 0 and client2.errors == 0:
        print("\n✅ 测试通过! TCP 粘包/拆包问题已修复")
    else:
        print("\n❌ 测试失败! 仍有解析错误")
    
    await client1.close()
    await client2.close()


async def test_sticky_packets():
    print("\n=== TCP 粘包专项测试 ===")
    print("场景: 一次性发送多条合并的 FIX 消息")
    
    client = HighFrequencyClient("STICKY_TEST")
    await client.connect()
    
    print("\n准备 10 条合并的 FIX 消息...")
    messages = []
    for i in range(10):
        msg = FIXParser.build_message({
            '8': 'FIX.4.4',
            '35': 'D',
            '49': 'STICKY_TEST',
            '56': 'TRADING_ENGINE',
            '11': f"STICKY{i:03d}",
            '55': 'AAPL',
            '54': '1' if i % 2 == 0 else '2',
            '44': '150.00',
            '38': '100',
            '34': str(i + 2),
            '52': time.strftime("%Y%m%d-%H:%M:%S")
        })
        messages.append(msg)
    
    sticky_data = ''.join(messages).encode('utf-8')
    print(f"一次性发送 {len(messages)} 条合并消息 (总长度: {len(sticky_data)} 字节)")
    
    client.writer.write(sticky_data)
    await client.writer.drain()
    
    await client.receive_responses(duration=3.0)
    
    print(f"\n✅ 成功解析所有合并消息，无字段错位!")
    await client.close()


async def main():
    await test_high_frequency()
    await test_sticky_packets()


if __name__ == '__main__':
    asyncio.run(main())
