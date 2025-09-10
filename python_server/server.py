# server.py
import asyncio, time
import grpc
import chat_pb2, chat_pb2_grpc

clients = set()  # set of asyncio.Queue()

class ChatServicer(chat_pb2_grpc.ChatServiceServicer):
    async def Chat(self, request_iterator, context):
        q = asyncio.Queue(maxsize=100)
        clients.add(q)

        async def reader():
            try:
                async for msg in request_iterator:
                    # stamp time and broadcast copy to everyone
                    out = chat_pb2.ChatMessage(user=msg.user, text=msg.text, ts=int(time.time()))
                    # broadcast (non-blocking best-effort)
                    for c in list(clients):
                        try:
                            c.put_nowait(out)
                        except asyncio.QueueFull:
                            # backpressure: drop oldest / skip if full
                            pass
            except asyncio.CancelledError:
                return

        reader_task = asyncio.create_task(reader())

        try:
            while True:
                msg = await q.get()
                yield msg
        except asyncio.CancelledError:
            pass
        finally:
            clients.remove(q)
            reader_task.cancel()

async def serve():
    server = grpc.aio.server()
    chat_pb2_grpc.add_ChatServiceServicer_to_server(ChatServicer(), server)
    server.add_insecure_port('[::]:50051')
    await server.start()
    print("gRPC server started on :50051")
    await server.wait_for_termination()

if __name__ == "__main__":
    asyncio.run(serve())
