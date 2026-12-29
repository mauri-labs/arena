//! Host one private, volatile, unrated Arena match in a desktop process.
//! Admission runs in process. The listener exposes only this match's WS upgrade.
mod distributed;
mod grid;
mod unrated;

use anyhow::{Result, ensure};
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
    middleware,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, oneshot},
};
use tokio_rustls::{TlsAcceptor, rustls::ServerConfig};
use tower::ServiceExt;

pub struct Host {
    pub admission: Vec<u8>,
    pub port: u16,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Drop for Host {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Host {
    pub fn bind(
        ip: Ipv4Addr,
        port: u16,
        tls: Arc<ServerConfig>,
        origin: String,
        release: String,
        count: u8,
    ) -> Result<Self> {
        ensure!(
            ip.is_private() || ip.is_loopback(),
            "private interface required"
        );
        ensure!((2..=8).contains(&count), "invalid seat count");
        let (stop, closed) = oneshot::channel();
        let (ready, receive) = std::sync::mpsc::sync_channel(1);
        let thread=std::thread::Builder::new().name("arena-room".into()).spawn(move||{
            let Ok(runtime)=tokio::runtime::Builder::new_current_thread().enable_all().build() else{return};
            runtime.block_on(async move{
                let setup=async {
                    let socket=TcpListener::bind(SocketAddrV4::new(ip,port)).await?;
                    let router=distributed::router(&origin,&release)?;
                    let route=if count==2 {"distributed"}else{"grid"};
                    let base=format!("/{route}/{release}");
                    let url=if count==2 {base.clone()}else{format!("{base}/{count}")};
                    let req=Request::post(url).header("origin",origin).body(Body::empty())?;
                    let response=router.clone().oneshot(req).await?;
                    ensure!(response.status()==StatusCode::OK,"room rejected");
                    let admission=to_bytes(response.into_body(),4096).await?.to_vec();
                    let data:serde_json::Value=serde_json::from_slice(&admission)?;
                    let room=data["room"].as_str().ok_or_else(||anyhow::anyhow!("missing room"))?;
                    let allowed=Arc::new(format!("{base}/{room}"));
                    let service=router.layer(middleware::from_fn(move|req:Request<Body>,next:middleware::Next|{
                        let path=allowed.clone();
                        async move{
                            if req.method()!=Method::GET||req.uri().path()!=path.as_str()||req.uri().query().is_some(){
                                return Err(StatusCode::NOT_FOUND);
                            }
                            Ok(next.run(req).await)
                        }
                    }));
                    Ok::<_,anyhow::Error>((socket,service,admission))
                }.await;
                let (socket,service,admission)=match setup{Ok(v)=>v,Err(e)=>{let _=ready.send(Err(e));return}};
                let Ok(addr)=socket.local_addr() else{return};
                if ready.send(Ok((admission,addr.port()))).is_err(){return}
                let tls=TlsAcceptor::from(tls);
                let permits=Arc::new(Semaphore::new(24));
                tokio::pin!(closed);
                loop {
                    let incoming=tokio::select!{biased;_=&mut closed=>break,v=socket.accept()=>v};
                    let Ok((tcp,remote))=incoming else{break};
                    if !matches!(remote.ip(),std::net::IpAddr::V4(v) if v.is_private()||v.is_loopback()){continue}
                    let Ok(slot)=permits.clone().try_acquire_owned() else{continue};
                    let _=tcp.set_nodelay(true);
                    let tls=tls.clone();
                    let service=service.clone();
                    tokio::spawn(async move{
                        let _slot=slot;
                        let Ok(Ok(stream))=tokio::time::timeout(Duration::from_secs(5),tls.accept(tcp)).await else{return};
                        let mut http=hyper::server::conn::http1::Builder::new();
                        http.timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(5)).keep_alive(false).max_buf_size(16384);
                        let _=http.serve_connection(TokioIo::new(stream),TowerToHyperService::new(service)).with_upgrades().await;
                    });
                }
            })
        })?;
        let (admission, port) = receive.recv_timeout(Duration::from_secs(6))??;
        Ok(Self {
            admission,
            port,
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}
