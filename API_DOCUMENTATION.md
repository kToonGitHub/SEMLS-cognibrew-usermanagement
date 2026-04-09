# User Management Service API Documentation

บริการจัดการผู้ใช้ (User Management Service) ประกอบด้วย 2 ส่วนหลักคือ **REST API** (ผ่าน Flask) และ **gRPC API** สำหรับการสื่อสารภายในระบบ โดยใช้ **JWT (JSON Web Token)** ในการยืนยันตัวตน

---

## 🔑 Authentication (การยืนยันตัวตน)

ทุก Endpoint (ยกเว้น `/token` และ `/user` [POST] สำหรับสมัครสมาชิก) จำเป็นต้องส่ง Token ผ่าน HTTP Header ดังนี้:
`Authorization: Bearer <your_access_token>`

---

## 1. REST API Endpoints

### 1.1 `POST /token`
* **Description:** ตรวจสอบรหัสผ่านและรับ JWT Token สำหรับเข้าใช้งานระบบ
* **Roles Required:** Public (ไม่ต้องใช้ Token)
* **Request Body (JSON):** ต้องการข้อมูลอีเมล (`username`) และรหัสผ่าน (`password`)
```json
{
  "username": "user@example.com",
  "password": "YourPassword123!"
}
```

### 1.2 `POST /user`
* **Description:** ลงทะเบียนผู้ใช้ใหม่
* **Roles Required:** Public
* **Request Body (JSON):** ข้อมูลที่ต้องระบุให้ครบถ้วน (`role` ต้องเป็น `Admin`, `Owner`, หรือ `User` และรหัสผ่านต้องมีอักขระพิเศษ ตัวพิมพ์เล็ก/ใหญ่ และตัวเลข ความยาว > 8 ตัว)
```json
{
  "name": "John",
  "surname": "Doe",
  "email": "john.doe@example.com",
  "role": "User",
  "pwd": "StrongPassword1!"
}
```

### 1.3 `GET /user`
* **Description:** ดึงรายชื่อผู้ใช้ทั้งหมด (หากเป็น Admin จะเห็นทั้งหมด หากเป็น User จะเห็นแค่ข้อมูลตัวเอง)
* **Roles Required:** Admin, Owner, User, Notifier
* **Request Body:** *ไม่มี*

### 1.4 `GET /user/<id>`
* **Description:** ดึงข้อมูลผู้ใช้รายบุคคลตาม ID (Frontend ID ที่เข้ารหัสแล้ว)
* **Roles Required:** Admin, Owner, User, Notifier
* **Request Body:** *ไม่มี*

### 1.5 `PATCH /user/<id>`
* **Description:** แก้ไขข้อมูลผู้ใช้บางส่วน (Partial Update)
* **Roles Required:** Admin, Owner, User
* **Request Body (JSON):** ส่งเฉพาะฟิลด์ที่ต้องการแก้ไขเท่านั้น (Optional)
```json
{
  "name": "Jane",
  "role": "Admin"
}
```

### 1.6 `PUT /user/<id>`
* **Description:** แก้ไขข้อมูลผู้ใช้ทั้งหมด (Full Replacement)
* **Roles Required:** Admin, Owner, User
* **Request Body (JSON):** ควรส่งข้อมูลมาครบทุกฟิลด์ หากไม่ส่งฟิลด์ใดมา ฟิลด์นั้นอาจถูกแทนที่ด้วย `None`
```json
{
  "name": "John",
  "surname": "Smith",
  "email": "john.smith@example.com",
  "role": "User",
  "pwd": "NewPassword2!"
}
```

### 1.7 `DELETE /user/<id>`
* **Description:** ลบผู้ใช้ในระบบ
* **Roles Required:** Admin, Owner, User
* **Request Body:** *ไม่มี*

### 1.8 `GET /health`
* **Description:** ตรวจสอบสถานะการทำงานของ Service
* **Roles Required:** Public
* **Request Body:** *ไม่มี*

> **หมายเหตุสำหรับ PATCH/PUT:** เมื่อมีการอัปเดตข้อมูล ระบบจะทำการบันทึกเหตุการณ์ลงใน **Outbox Table** (เช่น `UserPatched` หรือ `UserReplaced`) เพื่อส่งข้อมูลเหตุการณ์ไปยัง RabbitMQ โดยอัตโนมัติ

---

## 2. gRPC API (Internal Service)

**Service Name:** `user.v1.UserManagementService`

### RPC Methods:
1. **`GetUser(GetUserRequest) returns (User)`**
   * ใช้สำหรับดึงข้อมูลผู้ใช้คนเดียวผ่าน gRPC
   * ต้องมีการยืนยันตัวตนผ่าน gRPC Metadata (JWT)
2. **`BatchGetUsers(BatchGetUsersRequest) returns (BatchGetUsersResponse)`**
   * ใช้ดึงข้อมูลผู้ใช้หลายคนพร้อมกัน (รองรับการส่ง IDs สูงสุด 50 IDs ต่อครั้ง)

### Message Models:
* **`User` Object**: ประกอบด้วยฟิลด์ `id`, `name`, `surname`, `email`, และ `role`

---

## 3. Database Schema (PostgreSQL)

ตารางหลักที่ใช้งานในฐานข้อมูลมีดังนี้:

* **`user_data`**: ตารางเก็บข้อมูลผู้ใช้
  * `id`: BigSerial (Primary Key)
  * `role`: 'User', 'Admin', หรือ 'Owner' (Default: 'User')
  * `email`: CITEXT (Unique, Case-insensitive เพื่อป้องกันอีเมลซ้ำ)
  * `hash_pwd` และ `salt`: เก็บข้อมูลรหัสผ่านที่ถูกแฮชด้วย bcrypt
* **`outbox_events`**: ตารางเก็บ Event เพื่อรอการ Publish ไปยัง Message Broker
  * รองรับเหตุการณ์ประเภทต่างๆ เช่น `UserPatched`, `UserReplaced`, และ `UserSnapshot`

---

## 4. Integration & Environment

* **Ports Configuration**: REST API ทำงานบนพอร์ต `5001` และ gRPC ทำงานบนพอร์ต `50051`
* **Message Broker (RabbitMQ)**: 
  * ใช้ Exchange ชื่อ `user.events` สำหรับส่งต่อ Event การเปลี่ยนแปลงข้อมูล
  * ใช้ Exchange ชื่อ `user.commands` และ Queue ชื่อ `user.republish.q` สำหรับการสั่งให้ระบบสร้างข้อมูลผู้ใช้ (Snapshot) กลับเข้าไปใหม่
* **ID Encryption**: ระบบมีการเข้ารหัส ID ที่ใช้สื่อสารกับหน้าบ้าน (Frontend ID) ด้วยอัลกอริทึม **AES-256-CBC** จากนั้นแปลงเป็น Base64URL เพื่อความปลอดภัย ไม่ให้เปิดเผย ID จริงในฐานข้อมูล