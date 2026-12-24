use super::{ClientHandle, FileEvent, FrontendEvent, HashSet, Service, SocketAddr, io};
use input_event::{ClipboardEvent, ClipboardFile};
use tokio_util::sync::CancellationToken;

impl Service {
    pub(super) fn stage_files(&mut self, files: Vec<ClipboardFile>) {
        // File paths are local-only. Never let them enter the snapshot replay
        // pipeline, or replay the previous text/image on the next switch.
        self.clipboard_replay.invalidate();
        self.reset_clipboard_sends();
        self.file_sent.clear();
        let mut handles: HashSet<_> = self.client_manager.active_clients().into_iter().collect();
        handles.extend(self.incoming_conn_info.keys().copied());
        for handle in handles {
            self.file_jobs.stage(handle, files.clone());
        }
        self.pending_files = Some(files);
        self.notify_frontend(FrontendEvent::FileTransfers(self.file_jobs.snapshot()));
    }

    pub(super) fn clear_file_selection(&mut self) {
        if self.pending_files.take().is_some() {
            self.file_sent.clear();
            if self.file_jobs.clear_waiting() {
                self.notify_frontend(FrontendEvent::FileTransfers(self.file_jobs.snapshot()));
            }
        }
    }

    fn notify_file(&mut self, id: &str) {
        if let Some(record) = self.file_jobs.records.get(id).cloned() {
            self.notify_frontend(FrontendEvent::FileTransfer(record));
        }
    }

    pub(super) fn request_files(&self, handle: ClientHandle) {
        if !self.clipboard_enabled {
            return;
        }
        let Some(monitor) = &self.clipboard_monitor else {
            return;
        };
        let refresh = monitor.refresh();
        let events = self.file_event_tx.clone();
        tokio::task::spawn_local(async move {
            if let Err(error) = refresh.await {
                log::warn!("file selection refresh failed: {error}");
                return;
            }
            if events.send(FileEvent::Ready(handle)).is_err() {
                log::debug!("file selection consumer stopped");
            }
        });
    }

    fn share_files(&mut self, handle: ClientHandle) {
        let Some(files) = &self.pending_files else {
            return;
        };
        if !self.clipboard_enabled || !self.file_sent.insert(handle) {
            return;
        }
        let id = self.file_jobs.enqueue(handle, files.clone());
        self.notify_file(&id);
        self.start_next_file();
    }

    fn start_next_file(&mut self) {
        let Some(job) = self.file_jobs.next() else {
            return;
        };
        self.notify_file(&job.id);
        let incoming = self
            .incoming_conn_info
            .get(&job.handle)
            .map(|info| (info.addr, self.emulation.file_connection(info.addr)));
        let clients = self.client_manager.clone();
        let authorization = self.incoming_authorization.clone();
        let previous = self.outgoing_file_task.take();
        let sender = self.conn_sender.clone();
        let events = self.file_event_tx.clone();
        let port = self.port;
        let listeners = self.file_listeners.clone();
        self.outgoing_file_task = Some(tokio::task::spawn_local(async move {
            if let Some(previous) = previous {
                previous.abort();
                if let Err(error) = previous.await {
                    log::debug!("previous file worker ended: {error}");
                }
            }
            let result = async {
                let (conn, addr, session) = match incoming {
                    Some((addr, receiver)) => {
                        let conn = receiver.await.map_err(|error| error.to_string())?
                            .ok_or("file peer is not connected")?;
                        let session = authorization.token(addr, &conn)
                            .ok_or("file peer is no longer authorized")?;
                        (conn, addr, session)
                    }
                    None => {
                        let (conn, addr) = sender.file_connection(job.handle).await
                            .ok_or("file peer is not connected")?;
                        let session = clients.target_token(job.handle)
                            .ok_or("file target was removed")?;
                        (conn, addr, session)
                    }
                };
                let (progress, mut updates) = local_channel::mpsc::channel();
                let transfer = crate::file_transfer::send_on(
                    &listeners, conn, addr.ip(), job.files, port, Some(&progress),
                );
                tokio::pin!(transfer);
                loop {
                    tokio::select! {
                        biased;
                        _ = session.cancelled() => break Err("file session ended".to_string()),
                        result = &mut transfer => break result.map_err(|error| error.to_string()),
                        Some((done, total)) = updates.recv() => {
                            if events.send(FileEvent::Progress(job.id.clone(), done, total)).is_err() {
                                log::debug!("file progress consumer stopped");
                            }
                        }
                    }
                }
            }
            .await;
            if let Err(error) = &result {
                log::warn!("file job {} failed: {error}", job.id);
            }
            if events.send(FileEvent::Sent(job.id, result)).is_err() {
                log::debug!("file completion consumer stopped");
            }
        }));
    }

    pub(super) fn receive_files(
        &mut self,
        offer: crate::file_transfer::Offer,
        addr: SocketAddr,
        session: CancellationToken,
    ) {
        if !self.clipboard_enabled {
            return;
        }
        let Some(emulation) = self.clipboard_emulation.clone() else {
            return;
        };
        let directory = match emulation.destination_directory() {
            Ok(dir) => dir,
            Err(error) => {
                log::warn!("file download directory unavailable: {error}");
                self.notify_frontend(FrontendEvent::Error(error.to_string()));
                return;
            }
        };
        let id = format!("receive/{}/{}", addr.ip(), offer.id());
        if self.incoming_file_tasks.contains_key(&id) {
            log::info!("duplicate active file offer merged: {id}");
            self.file_jobs.touch(&id);
            self.notify_file(&id);
            return;
        }
        self.file_jobs
            .incoming(id.clone(), offer.count, offer.total);
        self.notify_file(&id);
        let recorder = self.clipboard_monitor.as_ref().map(|m| m.recorder());
        let events = self.file_event_tx.clone();
        let task_id = id.clone();
        let task = tokio::task::spawn_local(async move {
            let result = async {
                let snapshot = emulation.snapshot().await.map_err(|e| e.to_string())?;
                let (progress, mut updates) = local_channel::mpsc::channel();
                let transfer = crate::file_transfer::receive_with(
                    offer,
                    addr.ip(),
                    directory,
                    Some(&progress),
                    move |files| async move {
                        let event = ClipboardEvent::Files(files);
                        let advertised = emulation
                            .set_files_if_unchanged(event, snapshot, move |event| {
                                if let Some(recorder) = recorder {
                                    recorder.update(event);
                                }
                            })
                            .await
                            .map_err(io::Error::other)?;
                        if !advertised {
                            log::info!("file download completed; newer local clipboard preserved");
                        }
                        Ok(advertised)
                    },
                );
                tokio::pin!(transfer);
                loop {
                    tokio::select! {
                        biased;
                        _ = session.cancelled() => break Err("file session ended".to_string()),
                        result = &mut transfer => break result.map_err(|error| error.to_string()),
                        Some((done, total)) = updates.recv() => {
                            if events.send(FileEvent::Progress(task_id.clone(), done, total)).is_err() {
                                log::debug!("incoming file progress consumer stopped");
                            }
                        }
                    }
                }
            }
            .await;
            if let Err(error) = &result {
                log::warn!("incoming file job {task_id} failed: {error}");
            }
            if events.send(FileEvent::Received(task_id, result)).is_err() {
                log::debug!("incoming file completion consumer stopped");
            }
        });
        self.incoming_file_tasks.insert(id, task);
    }

    pub(super) fn handle_file_event(&mut self, event: FileEvent) {
        match event {
            FileEvent::Ready(handle) => {
                // The refresh response follows publication into the monitor queue.
                // Drain it before using pending_files, even if select picked this channel first.
                while let Some(event) = self.clipboard_monitor.as_mut().and_then(|m| m.try_recv()) {
                    self.handle_clipboard_event(Some(event));
                }
                self.share_files(handle);
            }
            FileEvent::Progress(id, done, total) => {
                self.file_jobs.progress(&id, done, total);
                self.notify_file(&id);
            }
            FileEvent::Sent(id, result) => {
                if self.file_jobs.active.as_deref() != Some(id.as_str()) {
                    return;
                }
                if result.is_err() {
                    self.file_sent.clear();
                }
                self.file_jobs
                    .finish(&id, result.map(|r| (r.reused, r.advertised)));
                self.notify_file(&id);
                self.start_next_file();
            }
            FileEvent::Received(id, result) => {
                if self.incoming_file_tasks.remove(&id).is_none() {
                    return;
                }
                let result = result.map(|r| {
                    if r.advertised {
                        self.clear_file_selection();
                        self.clipboard_replay.invalidate();
                        self.reset_clipboard_sends();
                    }
                    if let Some(record) = self.file_jobs.records.get_mut(&id) {
                        record.names = r.files.iter().map(|f| f.name.clone()).collect();
                    }
                    (r.reused, r.advertised)
                });
                self.file_jobs.finish(&id, result);
                self.notify_file(&id);
            }
        }
    }

    pub(super) fn cancel_file(&mut self, id: &str) {
        let active = self.file_jobs.cancel(id);
        if active {
            if let Some(task) = self.outgoing_file_task.as_ref() {
                task.abort();
            }
        }
        if let Some(task) = self.incoming_file_tasks.remove(id) {
            task.abort();
        }
        self.notify_file(id);
        self.start_next_file();
    }

    pub(super) fn cancel_all_files(&mut self) {
        self.file_listeners = Default::default();
        if let Some(task) = self.outgoing_file_task.take() {
            task.abort();
        }
        for (_, task) in self.incoming_file_tasks.drain() {
            task.abort();
        }
        let ids: Vec<_> = self
            .file_jobs
            .records
            .values()
            .filter(|r| {
                !matches!(
                    r.phase,
                    lan_mouse_ipc::FilePhase::Complete
                        | lan_mouse_ipc::FilePhase::Failed
                        | lan_mouse_ipc::FilePhase::Cancelled
                )
            })
            .map(|r| r.id.clone())
            .collect();
        for id in ids {
            self.file_jobs.cancel(&id);
        }
        self.notify_frontend(FrontendEvent::FileTransfers(self.file_jobs.snapshot()));
        self.pending_files = None;
        self.file_sent.clear();
        self.notify_frontend(FrontendEvent::ClipboardProgress {
            incoming: false,
            received: 0,
            total: 0,
        });
        log::info!("active file streams cancelled because clipboard sharing was disabled");
    }
}
