use std::{
    fmt::Display,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Arc, Mutex},
    thread,
    time::Duration,
};

trait Context<T> {
    fn context(self, context: &str) -> Result<T, String>;
}

impl<T, E: Display> Context<T> for Result<T, E> {
    fn context(self, context: &str) -> Result<T, String> {
        self.map_err(|e| format!("{}: {}", context, e))
    }
}

// It's own function so all errors can be handled uniformly in the caller.
fn handle_stream(mut stream: TcpStream) -> Result<(), String> {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    const CAPACITY: usize = 1024;
    let mut lines = BufReader::with_capacity(CAPACITY, &stream)
        .take(CAPACITY as u64)
        .lines();

    let first_line = lines
        .next()
        .ok_or("empty request")?
        .context("read first line from tcp stream")?;

    let mut split = first_line.trim().split(" ");

    let method = split.next().ok_or("no http method")?;
    dbg!(method);
    if method != "GET" {
        stream
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
            .and_then(|_| stream.flush())
            .context("write 405 to tcp stream")?;
        return Ok(());
    }

    // TODO: Path validation.
    let path = split.next().ok_or("no http path")?;
    dbg!(path);

    let version = split.next().ok_or("no http version")?;
    dbg!(version);
    if version != "HTTP/1.1" {
        return Err("http version not HTTP/1.1".into());
    }

    for header in lines {
        let header = header.context("read header from tcp stream")?;
        if header.is_empty() {
            break;
        }

        // TODO: Header validation.
        let mut split = header.trim().split(": ");
        let name = split.next().ok_or("no header name")?;
        let value = split.next().ok_or("no header value")?;
        dbg!((name, value));
    }

    let response: &[u8] = match path {
        "/health" => b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n200 OK",
        _ => b"HTTP/1.1 404 Not Found\r\nContent-Length: 13\r\n\r\n404 Not Found",
    };

    stream
        .write_all(response)
        .and_then(|_| stream.flush())
        .context("write response to tcp stream")?;
    Ok(())
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").expect("bind tcp listener to address");
    eprintln!("bound tcp listener to address");

    let (sender, receiver) = mpsc::channel::<TcpStream>();
    let receiver = Arc::new(Mutex::new(receiver));
    for _ in 0..8 {
        let receiver = receiver.clone();
        thread::spawn(move || loop {
            // TODO: unwrap()?
            let stream = receiver.lock().unwrap().recv().unwrap();
            handle_stream(stream)
                .context("handle stream")
                .unwrap_or_else(|e| eprintln!("{}", e));
        });
    }

    for stream in listener.incoming() {
        match stream.context("accept connection from tcp listener") {
            Err(error) => {
                eprintln!("{}", error);
                continue;
            }
            // TODO: unwrap()?
            Ok(stream) => sender.send(stream).unwrap(),
        };
    }
}
