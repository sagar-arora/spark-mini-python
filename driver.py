import time
import grpc
from concurrent import futures
import message_pb2 as pb
import message_pb2_grpc as rpc

class Driver(rpc.DriverServiceServicer):
    def __init__(self):
        self.executors = {}

    def RegisterExecutor(self, request, context):
        print(f"Executor {request.executor_id} registered")
        self.executors[request.executor_id] = request
        return pb.RegisterExecutorResponse(accepted=True)

    def Heartbeat(self, request, context):
        print(f"Heartbeat from {request.executor_id}")
        return pb.HeartbeatResponse(ok=True)

    def LaunchTask(self, request, context):
        print(f"Launching task {request.task_id} on {request.executor_id}")
        return pb.LaunchTaskResponse(accepted=True)

    def TaskStatusUpdate(self, request, context):
        print(
            f"Task {request.task_id} from {request.executor_id}: "
            f"{pb.TaskStatusUpdateRequest.Status.Name(request.status)}"
        )
        return pb.TaskStatusUpdateResponse(ok=True)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    rpc.add_DriverServiceServicer_to_server(Driver(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    print("Driver started")
    server.wait_for_termination()
