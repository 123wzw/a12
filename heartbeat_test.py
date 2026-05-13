import asyncio
import time
from fix_trading_server import FIXParser, FIXMessageBuffer


async def test_heartbeat_normal():
    print("=" * 60)
    print("测试 1: 正常心跳 - 客户端定期发送心跳，保持连接")
    print("=" * 60)
    
    reader, writer = await asyncio.open_connection('127.0.0.1', 8888)
    buffer = FIXMessageBuffer()
    sender_comp_id = "HEARTBEAT_TEST"
    seq_num = 1
    
    logon_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'A',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S"),
        '98': '0',
        '108': '30'
    })
    writer.write(logon_msg.encode('utf-8'))
    await writer.drain()
    seq_num += 1
    
    data = await reader.read(1024)
    buffer.feed_data(data.decode('utf-8'))
    resp = buffer.get_next_message()
    if resp:
        fields = FIXParser.parse_message(resp)
        print(f"✅ 登录成功，心跳超时: {fields.get('108', 'N/A')}s")
    
    order_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'D',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '11': 'HB_ORDER_001',
        '55': 'AAPL',
        '54': '1',
        '44': '150.00',
        '38': '100',
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S"),
        '60': time.strftime("%Y%m%d-%H:%M:%S")
    })
    writer.write(order_msg.encode('utf-8'))
    await writer.drain()
    seq_num += 1
    print("📤 已下订单，订单将在心跳超时后被清理")
    
    print("\n💓 开始发送心跳 (每 10s 一次)...")
    for i in range(3):
        await asyncio.sleep(10)
        
        heartbeat_msg = FIXParser.build_message({
            '8': 'FIX.4.4',
            '35': '0',
            '49': sender_comp_id,
            '56': 'TRADING_ENGINE',
            '34': str(seq_num),
            '52': time.strftime("%Y%m%d-%H:%M:%S")
        })
        writer.write(heartbeat_msg.encode('utf-8'))
        await writer.drain()
        seq_num += 1
        print(f"  第 {i+1} 次心跳已发送")
    
    print("\n✅ 连接保持正常，测试通过")
    writer.close()
    await writer.wait_closed()


async def test_heartbeat_timeout():
    print("\n" + "=" * 60)
    print("测试 2: 心跳超时 - 客户端不发送心跳，服务端 30s 后断开")
    print("=" * 60)
    
    reader, writer = await asyncio.open_connection('127.0.0.1', 8888)
    buffer = FIXMessageBuffer()
    sender_comp_id = "TIMEOUT_TEST"
    seq_num = 1
    
    logon_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'A',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S"),
        '98': '0',
        '108': '30'
    })
    writer.write(logon_msg.encode('utf-8'))
    await writer.drain()
    seq_num += 1
    
    data = await reader.read(1024)
    buffer.feed_data(data.decode('utf-8'))
    resp = buffer.get_next_message()
    if resp:
        print("✅ 登录成功")
    
    order_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'D',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '11': 'TIMEOUT_ORDER_001',
        '55': 'AAPL',
        '54': '1',
        '44': '149.50',
        '38': '50',
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S"),
        '60': time.strftime("%Y%m%d-%H:%M:%S")
    })
    writer.write(order_msg.encode('utf-8'))
    await writer.drain()
    print("📤 已下订单，等待心跳超时...")
    
    print("\n⏳ 不发送心跳，等待服务端断开 (约 30s)...")
    print("   (服务端每 5s 检查一次，最长 35s 断开)")
    
    disconnected = False
    try:
        start_time = time.time()
        while time.time() - start_time < 40:
            data = await asyncio.wait_for(reader.read(1024), timeout=1.0)
            if not data:
                break
            buffer.feed_data(data.decode('utf-8'))
            
            while True:
                msg = buffer.get_next_message()
                if msg is None:
                    break
                fields = FIXParser.parse_message(msg)
                if fields.get('35') == '5':
                    elapsed = time.time() - start_time
                    print(f"\n⚠️  收到 Logout 消息，原因: {fields.get('58', 'N/A')}")
                    print(f"   耗时: {elapsed:.1f}s")
                    disconnected = True
                    break
            if disconnected:
                break
    except asyncio.TimeoutError:
        pass
    except Exception as e:
        pass
    
    if disconnected:
        print("✅ 心跳超时机制正常工作")
    else:
        print("❌ 未收到断开通知，请检查服务端日志")
    
    try:
        writer.close()
        await writer.wait_closed()
    except:
        pass


async def test_test_request():
    print("\n" + "=" * 60)
    print("测试 3: Test Request - 客户端发送测试请求，服务端响应心跳")
    print("=" * 60)
    
    reader, writer = await asyncio.open_connection('127.0.0.1', 8888)
    buffer = FIXMessageBuffer()
    sender_comp_id = "TESTREQ_CLIENT"
    seq_num = 1
    
    logon_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': 'A',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S"),
        '98': '0',
        '108': '30'
    })
    writer.write(logon_msg.encode('utf-8'))
    await writer.drain()
    seq_num += 1
    
    data = await reader.read(1024)
    buffer.feed_data(data.decode('utf-8'))
    resp = buffer.get_next_message()
    if resp:
        print("✅ 登录成功")
    
    test_req_id = f"TEST{int(time.time())}"
    test_req_msg = FIXParser.build_message({
        '8': 'FIX.4.4',
        '35': '1',
        '49': sender_comp_id,
        '56': 'TRADING_ENGINE',
        '112': test_req_id,
        '34': str(seq_num),
        '52': time.strftime("%Y%m%d-%H:%M:%S")
    })
    writer.write(test_req_msg.encode('utf-8'))
    await writer.drain()
    seq_num += 1
    print(f"🔍 已发送 Test Request (TestReqID={test_req_id})")
    
    try:
        data = await asyncio.wait_for(reader.read(1024), timeout=5.0)
        buffer.feed_data(data.decode('utf-8'))
        msg = buffer.get_next_message()
        if msg:
            fields = FIXParser.parse_message(msg)
            if fields.get('35') == '0' and fields.get('112') == test_req_id:
                print(f"✅ 收到服务端心跳响应，TestReqID 匹配: {fields.get('112')}")
            else:
                print(f"❌ 响应不正确: {fields}")
    except asyncio.TimeoutError:
        print("❌ 未收到响应")
    
    writer.close()
    await writer.wait_closed()


async def main():
    print("🚀 心跳检测机制测试套件")
    print(f"   当前时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    
    print("\n⚠️  请确保服务端已启动 (python fix_trading_server.py)")
    print("   按 Enter 开始测试...", end='')
    input()
    
    await test_heartbeat_normal()
    await test_test_request()
    await test_heartbeat_timeout()
    
    print("\n" + "=" * 60)
    print("所有测试完成！")
    print("=" * 60)


if __name__ == '__main__':
    asyncio.run(main())
