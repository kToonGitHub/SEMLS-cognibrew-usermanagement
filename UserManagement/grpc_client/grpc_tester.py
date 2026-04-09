# run this application as module: python.exe -m swarch.grpc_client.grpc_tester

import grpc
from . import grpc_user_management_service_pb2 as pb2
from . import grpc_user_management_service_pb2_grpc as pb2_grpc


def main():
    # เชื่อมช่องทาง (insecure) — ในโปรดักชันควรใช้ TLS/SSL
    channel = grpc.insecure_channel("localhost:50051")
    stub = pb2_grpc.UserManagementServiceStub(channel)

    token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ3RFpXT2dmRVNNRHJJOHJJLWJXdVV3IiwiaWF0IjoxNzU3ODU3NTQ0LCJuYmYiOjE3NTc4NTc1NDQsImV4cCI6MTc1NzkyOTU0NCwicm9sZSI6IkFkbWluIiwiaXNzIjoic3dhcmNoLWFwcC1ncm91cCIsImF1ZCI6InN3YXJjaC1hcHAtYXVkaWVuY2UifQ.I0xrCtZLyckag4mH1hRgJmHoTSW5dOlop0Pog0h4wgI"
    metadata = (("authorization", f"Bearer {token}"),)
    # เรียกแบบเดี่ยว
    try:
        user = stub.GetUser(pb2.GetUserRequest(id="6lIl8dsh2Z7eAGsNpppwKQ"), timeout=2.0, metadata=metadata)
        print("✅ GetUser:", user)
    except grpc.RpcError as e:
        print("❌ GetUser error:", e.code().name, e.details())

    # เรียกแบบหลาย id
    try:
        resp = stub.BatchGetUsers(pb2.BatchGetUsersRequest(ids=['0gGK9--U-MKj_-suQf7MAw','qvfFE-e9Nh6_wXusGHXVBw']), timeout=3.0, metadata=metadata)
        print("✅ BatchGetUsers -> users:", [u.id for u in resp.users], "not_found:", list(resp.not_found_ids))
    except grpc.RpcError as e:
        print("❌ BatchGetUsers error:", e.code().name, e.details())


if __name__ == "__main__":
    main()
