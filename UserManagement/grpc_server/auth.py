from dataclasses import dataclass
from typing import Optional, Sequence, Dict, Any, Callable
import jwt
from jwt import InvalidTokenError
import datetime as dt
import contextvars
import grpc

# contextvar ไว้ให้ handler อ่าน claims ที่ decode ได้แล้ว
token_claims_ctx: contextvars.ContextVar[Optional[Dict[str, Any]]] = contextvars.ContextVar("token_claims", default=None)

@dataclass
class JWTConfig:
    secret_or_public_key: str            # HS256=shared secret, RS256=public key
    algorithms: Sequence[str] = ("HS256",)
    issuer: Optional[str] = None         # ตัวอย่าง: "https://auth.example.com"
    audience: Optional[str] = None       # ตัวอย่าง: "user-service"
    leeway_seconds: int = 30             # อนุโลม clock skew


def _extract_bearer_token(invocation_md: Optional[Sequence[grpc.aio.Metadata]] = None, md_kv: Optional[Sequence] = None) -> Optional[str]:
    """
    รองรับทั้ง handler_call_details.invocation_metadata (server) และ tuple metadata ปกติ
    คืนค่า token (string) ถ้าพบ 'authorization: Bearer <token>'
    """
    items = md_kv or invocation_md or []
    for k, v in items:
        if k.lower() == "authorization" and isinstance(v, str):
            parts = v.split()
            if len(parts) == 2 and parts[0].lower() == "bearer":
                return parts[1]
    return None


def verify_jwt_from_metadata(jwt_cfg: JWTConfig, md_items: Sequence) -> Dict[str, Any]:
    token = _extract_bearer_token(md_kv=md_items)
    if not token:
        # อ้างอิง RFC 6750 (แนวคิด WWW-Authenticate) แต่อยู่ใน details ของ gRPC
        raise grpc.RpcError(grpc.StatusCode.UNAUTHENTICATED, "missing bearer token")

    options = {"require": ["exp", "iat"], "verify_signature": True, "verify_exp": True, "verify_iat": True, "verify_nbf": True}
    try:
        claims = jwt.decode(
            token,
            key=jwt_cfg.secret_or_public_key,
            algorithms=jwt_cfg.algorithms,
            issuer=jwt_cfg.issuer if jwt_cfg.issuer else None,
            audience=jwt_cfg.audience if jwt_cfg.audience else None,
            leeway=jwt_cfg.leeway_seconds,
            options=options,
        )
        return claims
    except InvalidTokenError as e:
        # รวมสาเหตุทั่วไป เช่น expired, invalid signature, wrong aud/iss
        rpc = grpc.RpcError(grpc.StatusCode.UNAUTHENTICATED, f"invalid token: {str(e)}")
        raise rpc

class JwtAuthInterceptor(grpc.ServerInterceptor):
    """
    ตรวจ JWT ก่อนเข้า handler:
    - ถ้า method ถูกยกเว้น (exempt_methods) -> ไม่ตรวจ
    - ถ้าไม่ผ่าน -> abort ด้วย UNAUTHENTICATED
    - ถ้าผ่าน -> set claims ใน contextvar (token_claims_ctx)
    """
    def __init__(self, jwt_cfg: JWTConfig, exempt_methods: Optional[Sequence[str]] = None):
        self.jwt_cfg = jwt_cfg
        self.exempt = set(exempt_methods or [])

    def intercept_service(self, continuation, handler_call_details):
        method_full_name = handler_call_details.method  # เช่น "/user.v1.UserService/GetUser"
        handler = continuation(handler_call_details)

        # หากไม่มี handler (method ไม่ตรง) ส่งต่อ
        if handler is None:
            return None

        # ยกเว้น method ที่ไม่ต้อง auth (เช่น health)
        if method_full_name in self.exempt:
            return handler

        # เตรียม wrapper สำหรับแต่ละชนิดของ RPC
        def with_auth_unary_unary(request, context):
            md = tuple(handler_call_details.invocation_metadata or [])
            try:
                claims = verify_jwt_from_metadata(self.jwt_cfg, md)
                token_claims_ctx.set(claims)
            except grpc.RpcError as e:
                context.abort(grpc.StatusCode.UNAUTHENTICATED, e.details() if hasattr(e, "details") else "unauthenticated")
            return handler.unary_unary(request, context)

        def with_auth_unary_stream(request, context):
            md = tuple(handler_call_details.invocation_metadata or [])
            try:
                claims = verify_jwt_from_metadata(self.jwt_cfg, md)
                token_claims_ctx.set(claims)
            except grpc.RpcError as e:
                context.abort(grpc.StatusCode.UNAUTHENTICATED, e.details() if hasattr(e, "details") else "unauthenticated")
            return handler.unary_stream(request, context)

        # (ถ้าต้องการ รองรับ stream_stream / stream_unary เพิ่มเติม)
        if handler.unary_unary:
            return grpc.unary_unary_rpc_method_handler(
                with_auth_unary_unary,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer
            )
        if handler.unary_stream:
            return grpc.unary_stream_rpc_method_handler(
                with_auth_unary_stream,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer
            )

        # default: ไม่รองรับประเภทอื่นในตัวอย่างนี้ (หรือคุณจะหุ้มให้ครบก็ได้)
        return handler
