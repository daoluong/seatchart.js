use actix::prelude::*;
use actix_cors::Cors;
use actix_files::Files;
use actix_web::{App, Error, HttpRequest, HttpResponse, HttpServer, Responder, get, post, web};
use actix_web_actors::ws;
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

// --- DỮ LIỆU ---

#[derive(Serialize, Deserialize, Clone)]
struct Seat {
    id: String,
    title: String,
    x: u32,
    y: u32,
    color: String,
    angle: f64,
}

struct AppState {
    seats: Mutex<Vec<Seat>>,
    // Lưu trữ danh sách các trình duyệt đang kết nối WebSocket
    clients: Mutex<Vec<Addr<WsConnection>>>,
}

// --- WEBSOCKET ACTOR ---

// Thông điệp mà Server truyền tới WebSockets
#[derive(Message)]
#[rtype(result = "()")]
struct BroadcastMessage(String);

// Đại diện cho 1 kết nối WebSocket
struct WsConnection {
    state: web::Data<AppState>,
}

impl Actor for WsConnection {
    type Context = ws::WebsocketContext<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        // Cất địa chỉ (Addr) của thiết bị này vào danh sách ở AppState khi mới kết nối
        let addr = ctx.address();
        self.state.clients.lock().unwrap().push(addr);
    }

    fn stopping(&mut self, ctx: &mut Self::Context) -> Running {
        // Xóa thiết bị khỏi danh sách khi người dùng đóng trang web
        let addr = ctx.address();
        let mut clients = self.state.clients.lock().unwrap();
        clients.retain(|client| client != &addr);
        Running::Stop
    }
}

// Xử lý gửi tin nhắn string xuống Javascript
impl Handler<BroadcastMessage> for WsConnection {
    type Result = ();
    fn handle(&mut self, msg: BroadcastMessage, ctx: &mut Self::Context) {
        ctx.text(msg.0); // Bắn text dứoi dạng JSON
    }
}

// Hàm cần thiết để duy trì luồng WS (Dù chúng ta chỉ gửi đi chứ không nhận gì từ WS)
impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for WsConnection {
    fn handle(&mut self, _msg: Result<ws::Message, ws::ProtocolError>, _ctx: &mut Self::Context) {}
}

// --- REST API ENDPOINTS ---

#[get("/api/seats")]
async fn get_seats(data: web::Data<AppState>) -> impl Responder {
    let seats = data.seats.lock().unwrap();
    HttpResponse::Ok().json(&*seats)
}

#[derive(Deserialize)]
struct BookRequest {
    seat_id: String,
}

#[post("/api/book")]
async fn book_seat(req: web::Json<BookRequest>, data: web::Data<AppState>) -> impl Responder {
    let mut seats = data.seats.lock().unwrap();

    if let Some(seat) = seats.iter_mut().find(|s| s.id == req.seat_id) {
        if seat.color == "red" {
            return HttpResponse::BadRequest().body("Ghế này đã được đặt!");
        }

        seat.color = "red".to_string(); // Cập nhật màu ghế thành đỏ

        // BẮN BROADCAST (Real-time updates): Gửi ghế đã cập nhật cho toàn bộ Users
        let msg_str = serde_json::to_string(&seat).unwrap();
        let clients = data.clients.lock().unwrap();
        for client in clients.iter() {
            client.do_send(BroadcastMessage(msg_str.clone()));
        }

        HttpResponse::Ok().json(seat)
    } else {
        HttpResponse::NotFound().body("Không tìm thấy ghế.")
    }
}

// Endpoint mở kết nối WebSocket
#[get("/ws")]
async fn ws_index(
    req: HttpRequest,
    stream: web::Payload,
    data: web::Data<AppState>,
) -> Result<HttpResponse, Error> {
    ws::start(
        WsConnection {
            state: data.clone(),
        },
        &req,
        stream,
    )
}

// --- SERVER KHỞI ĐỘNG ---

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // 5 ghế mẫu khởi tạo
    let mut initial_seats = Vec::new();
    let num_seats = 20;
    let radius = 150.0;
    let center_x = 200.0;
    let center_y = 200.0;

    for i in 0..num_seats {
        let angle_rad = (i as f64) * 2.0 * std::f64::consts::PI / (num_seats as f64);
        let x = (center_x + radius * angle_rad.cos()).round() as u32;
        let y = (center_y + radius * angle_rad.sin()).round() as u32;

        let dx = center_x - (x as f64);
        let dy = center_y - (y as f64);
        let mut angle_deg = dy.atan2(dx).to_degrees();
        // Adjust angle to be pointing towards the center (using 90 degree offset for triangle pointing up by default)
        angle_deg += 90.0;

        initial_seats.push(Seat {
            id: format!("S{}", i + 1),
            title: format!("S{}", i + 1),
            x,
            y,
            color: if i == 0 { "red".into() } else { "green".into() },
            angle: angle_deg,
        });
    }

    let app_state = web::Data::new(AppState {
        seats: Mutex::new(initial_seats),
        clients: Mutex::new(vec![]), // Danh sách rỗng ban đầu
    });

    println!("Server đang chạy tại http://127.0.0.1:8099");

    HttpServer::new(move || {
        let cors = Cors::permissive(); // Hỗ trợ CORS
        App::new()
            .wrap(cors)
            .app_data(app_state.clone())
            .service(get_seats)
            .service(book_seat)
            .service(ws_index) // Đăng ký route websockets
            .service(Files::new("/", "./static").index_file("index.html"))
    })
    .bind(("127.0.0.1", 8099))?
    .run()
    .await
}
