import asyncio
import time
from collections import deque
from typing import Dict, Deque, Optional, List, Set


class FIXParser:
    SOH = '\x01'
    BEGIN_STRING = '8=FIX.4.4' + SOH
    BEGIN_STRING_LEN = len(BEGIN_STRING)
    
    @staticmethod
    def parse_message(message: str) -> Dict[str, str]:
        fields = {}
        for part in message.strip().split(FIXParser.SOH):
            if '=' in part:
                key, value = part.split('=', 1)
                fields[key] = value
        return fields
    
    @staticmethod
    def build_message(fields: Dict[str, str]) -> str:
        sorted_fields = ['8', '9', '35']
        remaining_fields = [k for k in fields.keys() if k not in sorted_fields and k != '10']
        
        body_parts = []
        body_parts.append(f"35={fields['35']}")
        for k in remaining_fields:
            body_parts.append(f"{k}={fields[k]}")
        body = FIXParser.SOH.join(body_parts) + FIXParser.SOH
        
        body_length = len(body)
        
        header_and_body = (
            f"8={fields['8']}{FIXParser.SOH}"
            f"9={body_length}{FIXParser.SOH}"
            f"{body}"
        )
        
        checksum = FIXParser._calculate_checksum(header_and_body)
        
        return f"{header_and_body}10={checksum}{FIXParser.SOH}"
    
    @staticmethod
    def _calculate_checksum(message: str) -> str:
        total = sum(ord(c) for c in message)
        return f"{total % 256:03d}"
    
    @staticmethod
    def validate_checksum(message: str) -> bool:
        if '10=' not in message:
            return False
        
        msg_without_checksum = message[:message.rfind('10=')]
        checksum_start = message.rfind('10=') + 3
        checksum_end = message.find(FIXParser.SOH, checksum_start)
        if checksum_end == -1:
            checksum_end = len(message)
        
        received_checksum = message[checksum_start:checksum_end]
        calculated_checksum = FIXParser._calculate_checksum(msg_without_checksum)
        return received_checksum == calculated_checksum
    
    @staticmethod
    def extract_body_length(message: str) -> Optional[int]:
        start = message.find('9=')
        if start == -1:
            return None
        end = message.find(FIXParser.SOH, start)
        if end == -1:
            return None
        try:
            return int(message[start + 2 : end])
        except ValueError:
            return None


class FIXMessageBuffer:
    def __init__(self):
        self._buffer = ''
    
    def feed_data(self, data: str):
        self._buffer += data
    
    def get_next_message(self) -> Optional[str]:
        while True:
            begin_idx = self._buffer.find(FIXParser.BEGIN_STRING)
            if begin_idx == -1:
                self._buffer = ''
                return None
            
            if begin_idx > 0:
                self._buffer = self._buffer[begin_idx:]
            
            body_length = FIXParser.extract_body_length(self._buffer)
            if body_length is None:
                return None
            
            body_start_idx = self._buffer.find(FIXParser.SOH, self._buffer.find('9=')) + 1
            if body_start_idx == 0:
                return None
            
            expected_total_len = body_start_idx + body_length
            checksum_len = 8
            
            if len(self._buffer) < expected_total_len + checksum_len:
                return None
            
            candidate_message = self._buffer[:expected_total_len + checksum_len]
            
            if FIXParser.validate_checksum(candidate_message):
                self._buffer = self._buffer[expected_total_len + checksum_len:]
                return candidate_message
            else:
                self._buffer = self._buffer[len(FIXParser.BEGIN_STRING):]


class Order:
    def __init__(self, cl_ord_id: str, symbol: str, side: str, price: float, quantity: int, sender_comp_id: str):
        self.cl_ord_id = cl_ord_id
        self.symbol = symbol
        self.side = side
        self.price = price
        self.quantity = quantity
        self.leaves_quantity = quantity
        self.sender_comp_id = sender_comp_id
        self.order_id = f"ORD{int(time.time() * 1000000)}"
        self.transact_time = time.strftime("%Y%m%d-%H:%M:%S")


class OrderBook:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._bids: Dict[str, Deque[Order]] = {}
        self._asks: Dict[str, Deque[Order]] = {}
        self._exec_id_counter = 0
    
    def _get_next_exec_id(self) -> str:
        self._exec_id_counter += 1
        return f"EXEC{self._exec_id_counter:010d}"
    
    async def add_order(self, order: Order) -> List[Dict]:
        async with self._lock:
            exec_reports = []
            
            if order.symbol not in self._bids:
                self._bids[order.symbol] = deque()
            if order.symbol not in self._asks:
                self._asks[order.symbol] = deque()
            
            if order.side == '1':
                exec_reports = await self._match_buy_order(order)
                if order.leaves_quantity > 0:
                    self._bids[order.symbol].append(order)
            else:
                exec_reports = await self._match_sell_order(order)
                if order.leaves_quantity > 0:
                    self._asks[order.symbol].append(order)
            
            return exec_reports
    
    async def _match_buy_order(self, buy_order: Order) -> List[Dict]:
        exec_reports = []
        asks = self._asks.get(buy_order.symbol, deque())
        
        while asks and buy_order.leaves_quantity > 0:
            ask = asks[0]
            if ask.price > buy_order.price:
                break
            
            match_qty = min(buy_order.leaves_quantity, ask.leaves_quantity)
            exec_price = ask.price
            
            buy_order.leaves_quantity -= match_qty
            ask.leaves_quantity -= match_qty
            
            exec_reports.append(self._create_exec_report(
                buy_order, '2', match_qty, exec_price, ask.order_id
            ))
            exec_reports.append(self._create_exec_report(
                ask, '2', match_qty, exec_price, buy_order.order_id
            ))
            
            if ask.leaves_quantity == 0:
                asks.popleft()
        
        if buy_order.leaves_quantity > 0 and not exec_reports:
            exec_reports.append(self._create_exec_report(buy_order, '0', 0, 0, ''))
        elif buy_order.leaves_quantity > 0:
            exec_reports.append(self._create_exec_report(buy_order, '1', buy_order.leaves_quantity, buy_order.price, ''))
        
        return exec_reports
    
    async def _match_sell_order(self, sell_order: Order) -> List[Dict]:
        exec_reports = []
        bids = self._bids.get(sell_order.symbol, deque())
        
        while bids and sell_order.leaves_quantity > 0:
            bid = bids[0]
            if bid.price < sell_order.price:
                break
            
            match_qty = min(sell_order.leaves_quantity, bid.leaves_quantity)
            exec_price = bid.price
            
            sell_order.leaves_quantity -= match_qty
            bid.leaves_quantity -= match_qty
            
            exec_reports.append(self._create_exec_report(
                sell_order, '2', match_qty, exec_price, bid.order_id
            ))
            exec_reports.append(self._create_exec_report(
                bid, '2', match_qty, exec_price, sell_order.order_id
            ))
            
            if bid.leaves_quantity == 0:
                bids.popleft()
        
        if sell_order.leaves_quantity > 0 and not exec_reports:
            exec_reports.append(self._create_exec_report(sell_order, '0', 0, 0, ''))
        elif sell_order.leaves_quantity > 0:
            exec_reports.append(self._create_exec_report(sell_order, '1', sell_order.leaves_quantity, sell_order.price, ''))
        
        return exec_reports
    
    async def remove_client_orders(self, sender_comp_id: str) -> int:
        async with self._lock:
            removed_count = 0
            
            for symbol in self._bids:
                original_len = len(self._bids[symbol])
                self._bids[symbol] = deque(
                    order for order in self._bids[symbol]
                    if order.sender_comp_id != sender_comp_id
                )
                removed_count += original_len - len(self._bids[symbol])
            
            for symbol in self._asks:
                original_len = len(self._asks[symbol])
                self._asks[symbol] = deque(
                    order for order in self._asks[symbol]
                    if order.sender_comp_id != sender_comp_id
                )
                removed_count += original_len - len(self._asks[symbol])
            
            return removed_count
    
    def _create_exec_report(self, order: Order, exec_type: str, last_qty: int, last_px: float, contra_order_id: str) -> Dict:
        return {
            '8': 'FIX.4.4',
            '35': '8',
            '37': order.order_id,
            '11': order.cl_ord_id,
            '17': self._get_next_exec_id(),
            '39': exec_type,
            '54': order.side,
            '55': order.symbol,
            '150': exec_type,
            '151': str(order.leaves_quantity),
            '14': str(order.quantity - order.leaves_quantity),
            '32': str(last_qty),
            '31': str(last_px),
            '60': order.transact_time,
            '49': 'TRADING_ENGINE',
            '56': order.sender_comp_id,
            '38': str(order.quantity),
            '44': str(order.price)
        }


class ClientSession:
    def __init__(self, sender_comp_id: str, writer: asyncio.StreamWriter, heartbeat_timeout: int = 30):
        self.sender_comp_id = sender_comp_id
        self.writer = writer
        self.heartbeat_timeout = heartbeat_timeout
        self.last_msg_time = time.time()
        self.msg_seq_num = 1
        self.is_connected = True


class FIXServer:
    def __init__(self, host: str = '127.0.0.1', port: int = 8888, heartbeat_timeout: int = 30):
        self.host = host
        self.port = port
        self.heartbeat_timeout = heartbeat_timeout
        self.order_book = OrderBook()
        self._sessions: Dict[str, ClientSession] = {}
        self._heartbeat_task: Optional[asyncio.Task] = None
    
    async def _heartbeat_monitor(self):
        while True:
            await asyncio.sleep(5)
            current_time = time.time()
            
            sessions_to_remove = []
            for sender_comp_id, session in self._sessions.items():
                elapsed = current_time - session.last_msg_time
                if elapsed > self.heartbeat_timeout:
                    print(f"⚠️ 客户端 {sender_comp_id} 心跳超时 ({elapsed:.1f}s > {self.heartbeat_timeout}s)")
                    sessions_to_remove.append(sender_comp_id)
            
            for sender_comp_id in sessions_to_remove:
                await self._terminate_session(sender_comp_id)
    
    async def _terminate_session(self, sender_comp_id: str):
        if sender_comp_id not in self._sessions:
            return
        
        session = self._sessions[sender_comp_id]
        session.is_connected = False
        
        logout_msg = FIXParser.build_message({
            '8': 'FIX.4.4',
            '35': '5',
            '49': 'TRADING_ENGINE',
            '56': sender_comp_id,
            '34': str(session.msg_seq_num),
            '52': time.strftime("%Y%m%d-%H:%M:%S"),
            '58': 'Heartbeat timeout'
        })
        
        try:
            session.writer.write(logout_msg.encode('utf-8'))
            await session.writer.drain()
        except:
            pass
        
        removed_count = await self.order_book.remove_client_orders(sender_comp_id)
        print(f"🧹 已清理 {sender_comp_id} 的 {removed_count} 条未成交订单")
        
        session.writer.close()
        try:
            await session.writer.wait_closed()
        except:
            pass
        
        del self._sessions[sender_comp_id]
        print(f"🔌 客户端 {sender_comp_id} 连接已断开")
    
    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        addr = writer.get_extra_info('peername')
        print(f"新连接来自: {addr}")
        sender_comp_id = None
        buffer = FIXMessageBuffer()
        
        try:
            while True:
                data = await reader.read(8192)
                if not data:
                    break
                
                buffer.feed_data(data.decode('utf-8'))
                
                while True:
                    message = buffer.get_next_message()
                    if message is None:
                        break
                    
                    fields = FIXParser.parse_message(message)
                    msg_type = fields.get('35')
                    msg_sender = fields.get('49', '')
                    
                    if sender_comp_id:
                        if sender_comp_id in self._sessions:
                            self._sessions[sender_comp_id].last_msg_time = time.time()
                    
                    if msg_type == 'A':
                        sender_comp_id = msg_sender
                        response = self._handle_logon(fields)
                        if response:
                            resp_msg = FIXParser.build_message(response)
                            writer.write(resp_msg.encode('utf-8'))
                            await writer.drain()
                            
                            session = ClientSession(sender_comp_id, writer, self.heartbeat_timeout)
                            self._sessions[sender_comp_id] = session
                            print(f"✅ 客户端 {sender_comp_id} 登录成功 (心跳超时: {self.heartbeat_timeout}s)")
                    
                    elif msg_type == '0':
                        if sender_comp_id and sender_comp_id in self._sessions:
                            session = self._sessions[sender_comp_id]
                            test_req_id = fields.get('112', '')
                            
                            response = {
                                '8': 'FIX.4.4',
                                '35': '0',
                                '49': 'TRADING_ENGINE',
                                '56': sender_comp_id,
                                '34': str(session.msg_seq_num),
                                '52': time.strftime("%Y%m%d-%H:%M:%S")
                            }
                            if test_req_id:
                                response['112'] = test_req_id
                            
                            session.msg_seq_num += 1
                            resp_msg = FIXParser.build_message(response)
                            writer.write(resp_msg.encode('utf-8'))
                            await writer.drain()
                            print(f"💓 收到 {sender_comp_id} 心跳，已响应")
                    
                    elif msg_type == '1':
                        if sender_comp_id and sender_comp_id in self._sessions:
                            session = self._sessions[sender_comp_id]
                            test_req_id = fields.get('112', f"TEST{int(time.time())}")
                            
                            response = {
                                '8': 'FIX.4.4',
                                '35': '0',
                                '49': 'TRADING_ENGINE',
                                '56': sender_comp_id,
                                '34': str(session.msg_seq_num),
                                '52': time.strftime("%Y%m%d-%H:%M:%S"),
                                '112': test_req_id
                            }
                            
                            session.msg_seq_num += 1
                            resp_msg = FIXParser.build_message(response)
                            writer.write(resp_msg.encode('utf-8'))
                            await writer.drain()
                            print(f"🔍 收到 {sender_comp_id} 测试请求，已响应心跳")
                    
                    elif msg_type == 'D':
                        if sender_comp_id and sender_comp_id in self._sessions:
                            session = self._sessions[sender_comp_id]
                            
                            order = Order(
                                cl_ord_id=fields.get('11', ''),
                                symbol=fields.get('55', ''),
                                side=fields.get('54', ''),
                                price=float(fields.get('44', 0)),
                                quantity=int(fields.get('38', 0)),
                                sender_comp_id=sender_comp_id
                            )
                            exec_reports = await self.order_book.add_order(order)
                            
                            for report in exec_reports:
                                target_comp = report.get('56')
                                if target_comp in self._sessions:
                                    target_session = self._sessions[target_comp]
                                    target_session.msg_seq_num += 1
                                    report['34'] = str(target_session.msg_seq_num)
                                    report['52'] = time.strftime("%Y%m%d-%H:%M:%S")
                                    resp_msg = FIXParser.build_message(report)
                                    target_session.writer.write(resp_msg.encode('utf-8'))
                                    await target_session.writer.drain()
                                    print(f"📤 发送成交回报给 {target_comp}: {report.get('150', '')}")
        
        except Exception as e:
            print(f"处理客户端错误: {e}")
            import traceback
            traceback.print_exc()
        finally:
            if sender_comp_id:
                await self._terminate_session(sender_comp_id)
            print(f"客户端 {addr} 断开连接")
    
    def _handle_logon(self, fields: Dict[str, str]) -> Dict:
        sender_comp = fields.get('49', '')
        return {
            '8': 'FIX.4.4',
            '35': 'A',
            '49': 'TRADING_ENGINE',
            '56': sender_comp,
            '34': '1',
            '52': time.strftime("%Y%m%d-%H:%M:%S"),
            '98': '0',
            '108': str(self.heartbeat_timeout)
        }
    
    async def start(self):
        self._heartbeat_task = asyncio.create_task(self._heartbeat_monitor())
        
        server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port,
            limit=256 * 1024
        )
        print(f"✅ FIX 交易服务器启动在 {self.host}:{self.port}")
        print(f"⏱️  心跳超时: {self.heartbeat_timeout} 秒")
        print(f"🔍 心跳监控已启动")
        async with server:
            await server.serve_forever()


async def main():
    server = FIXServer()
    await server.start()


if __name__ == '__main__':
    asyncio.run(main())
