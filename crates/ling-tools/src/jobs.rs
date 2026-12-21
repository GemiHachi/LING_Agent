use anyhow::{Context, Result, bail};
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};
use serde_json::{Value, json};
use std::{collections::HashMap, io::{Read, Write}, path::{Path, PathBuf}, sync::{Arc, Mutex}, time::{Duration, Instant}};
use tokio_util::sync::CancellationToken;

type Child = Box<dyn portable_pty::Child + Send + Sync>;
struct Output { bytes: Vec<u8>, skipped: usize, done: bool, code: Option<u32>, timed_out: bool }
struct Job {
    child: Mutex<Child>, input: Mutex<Box<dyn Write + Send>>, _master: Mutex<Box<dyn MasterPty + Send>>,
    output: Mutex<Output>, tree: Tree,
}
#[derive(Clone, Default)]
pub struct Jobs { inner: Arc<Mutex<HashMap<String, Arc<Job>>>> }
fn count_dsr_queries(chunk: &[u8], matched: &mut usize) -> usize {
    // 响应 Windows ConPTY / 终端程序发出的光标位置查询 (ESC[6n)，避免前台命令死锁至超时。
    const DSR: &[u8] = b"\x1b[6n";
    let mut count = 0;
    for &b in chunk {
        if b == DSR[*matched] {
            *matched += 1;
            if *matched == DSR.len() {
                count += 1;
                *matched = 0;
            }
        } else {
            *matched = usize::from(b == DSR[0]);
        }
    }
    count
}
fn executable(name: &str) -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|paths| std::env::split_paths(&paths).map(|p| p.join(name)).find(|p| p.is_file()))
}
fn command(text: &str) -> CommandBuilder {
    #[cfg(unix)] {
        let shell = std::env::var_os("SHELL").map(PathBuf::from).filter(|p| p.is_file()).or_else(|| executable("bash")).unwrap_or_else(|| PathBuf::from("/bin/sh"));
        let mut cmd = CommandBuilder::new(shell); cmd.args(["-lc", text]); cmd
    }
    #[cfg(windows)] {
        let shell = executable("pwsh.exe").unwrap_or_else(|| PathBuf::from("powershell.exe"));
        let mut cmd = CommandBuilder::new(shell); cmd.args(["-NoLogo", "-NoProfile", "-Command", text]); cmd
    }
}
impl Jobs {
    pub fn start(&self, text: &str, cwd: &Path, timeout: u64) -> Result<String> {
        let pair = native_pty_system().openpty(PtySize { rows: 30, cols: 120, pixel_width: 0, pixel_height: 0 })?;
        let mut cmd = command(text); cmd.cwd(cwd); cmd.env_remove("DEEPSEEK_API_KEY");
        let mut child = pair.slave.spawn_command(cmd)?; drop(pair.slave);
        let pid = child.process_id().context("无法取得命令进程号")?;
        let tree = match Tree::new(pid) { Ok(tree) => tree, Err(e) => { let _ = child.kill(); return Err(e); } };
        let mut reader = pair.master.try_clone_reader()?; let input = pair.master.take_writer()?;
        let job = Arc::new(Job { child: Mutex::new(child), input: Mutex::new(input), _master: Mutex::new(pair.master), output: Mutex::new(Output { bytes: vec![], skipped: 0, done: false, code: None, timed_out: false }), tree });
        let id = format!("j{}", uuid::Uuid::new_v4().simple());
        self.inner.lock().unwrap().insert(id.clone(), job.clone());
        let reading = job.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 8192];
            let mut dsr_matched = 0usize;
            while let Ok(n) = reader.read(&mut buf) {
                if n == 0 { break; }
                let replies = count_dsr_queries(&buf[..n], &mut dsr_matched);
                if replies > 0 {
                    if let Ok(mut input) = reading.input.lock() {
                        for _ in 0..replies {
                            let _ = input.write_all(b"\x1b[1;1R");
                        }
                        let _ = input.flush();
                    }
                }
                let mut out = reading.output.lock().unwrap(); out.bytes.extend_from_slice(&buf[..n]);
                if out.bytes.len() > 1_000_000 {
                    let count = out.bytes.len() - 500_000; out.bytes.drain(..count); out.skipped += count;
                }
            }
        });
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(timeout.clamp(1, 18000));
            loop {
                let status = job.child.lock().unwrap().try_wait();
                match status {
                    Ok(Some(status)) => { job.tree.kill(); let mut out = job.output.lock().unwrap(); out.done = true; out.code = Some(status.exit_code()); break; }
                    Err(_) => { job.tree.kill(); job.output.lock().unwrap().done = true; break; }
                    _ => {}
                }
                if Instant::now() >= deadline {
                    job.tree.kill(); let _ = job.child.lock().unwrap().kill();
                    job.output.lock().unwrap().timed_out = true;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        Ok(id)
    }
    fn job(&self, id: &str) -> Result<Arc<Job>> { self.inner.lock().unwrap().get(id).cloned().context("找不到这个命令作业") }
    pub fn output(&self, id: &str) -> Result<Value> {
        let job = self.job(id)?; let mut out = job.output.lock().unwrap();
        let text = String::from_utf8_lossy(&std::mem::take(&mut out.bytes)).into_owned(); let skipped = std::mem::take(&mut out.skipped);
        Ok(json!({"job_id":id,"output":super::truncate(&text),"done":out.done,"exit_code":out.code,"timed_out":out.timed_out,"discarded_bytes":skipped}))
    }
    pub fn input(&self, id: &str, text: &str) -> Result<Value> {
        let job = self.job(id)?;
        if job.output.lock().unwrap().done { bail!("命令已结束"); }
        let mut input = job.input.lock().unwrap(); input.write_all(text.as_bytes())?; input.flush()?;
        Ok(json!({"job_id":id,"written":text.len()}))
    }
    pub fn kill(&self, id: &str) -> Result<Value> {
        let job = self.job(id)?; job.tree.kill(); let _ = job.child.lock().unwrap().kill(); Ok(json!({"job_id":id,"stopped":true}))
    }
    pub fn kill_all(&self) { for job in self.inner.lock().unwrap().values() { if !job.output.lock().unwrap().done { job.tree.kill(); let _ = job.child.lock().unwrap().kill(); } } }
    #[cfg(test)]
    pub async fn wait(&self, id: &str, cancel: CancellationToken) -> Result<Value> {
        self.wait_steer(id,cancel,None).await
    }
    pub async fn wait_steer(&self,id:&str,cancel:CancellationToken,mut steer:Option<tokio::sync::watch::Receiver<u64>>)->Result<Value> {
        let mut all = String::new(); let mut grace=None;
        loop {
            tokio::select! {
                _ = cancel.cancelled() => { self.kill(id)?; bail!("命令被打断"); },
                changed=async {match steer.as_mut(){Some(rx)=>rx.changed().await,None=>std::future::pending().await}}, if grace.is_none() => {
                    if changed.is_ok(){grace=Some(Instant::now()+Duration::from_secs(1));}else{steer=None;}
                }
                _ = tokio::time::sleep(Duration::from_millis(75)) => {}
            }
            let mut out = self.output(id)?;
            all.push_str(out["output"].as_str().unwrap_or_default()); all = super::truncate(&all);
            if out["done"] != true && grace.is_some_and(|deadline|Instant::now()>=deadline) {
                out["output"]=all.into();out["background"]=true.into();return Ok(out);
            }
            if out["done"] == true {
                // 给 PTY 读取线程一次排空尾部输出的机会。
                tokio::time::sleep(Duration::from_millis(50)).await;
                all.push_str(self.output(id)?["output"].as_str().unwrap_or_default());
                out["output"] = super::truncate(&all).into(); return Ok(out);
            }
        }
    }
}

#[cfg(unix)]
struct Tree { pid: i32 }
#[cfg(unix)]
impl Tree {
    fn new(pid: u32) -> Result<Self> { Ok(Self { pid: pid.try_into()? }) }
    fn kill(&self) { unsafe { libc::kill(-self.pid, libc::SIGKILL); } }
}
#[cfg(windows)]
struct Tree { handle: isize }
#[cfg(windows)]
impl Tree {
    fn new(pid: u32) -> Result<Self> {
        use windows_sys::Win32::{Foundation::CloseHandle, System::{JobObjects::*, Threading::*}};
        unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if job.is_null() { return Err(std::io::Error::last_os_error().into()); }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(job, JobObjectExtendedLimitInformation, &info as *const _ as _, std::mem::size_of_val(&info) as u32) == 0 { CloseHandle(job); return Err(std::io::Error::last_os_error().into()); }
            let process = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid);
            if process.is_null() { CloseHandle(job); return Err(std::io::Error::last_os_error().into()); }
            let assigned = AssignProcessToJobObject(job, process); CloseHandle(process);
            if assigned == 0 { CloseHandle(job); return Err(std::io::Error::last_os_error().into()); }
            Ok(Self { handle: job as isize })
        }
    }
    fn kill(&self) { unsafe { windows_sys::Win32::System::JobObjects::TerminateJobObject(self.handle as _, 1); } }
}
#[cfg(windows)]
impl Drop for Tree { fn drop(&mut self) { unsafe { windows_sys::Win32::Foundation::CloseHandle(self.handle as _); } } }

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn step2_steer_promotes_long_command() {
        let jobs=Jobs::default();
        #[cfg(unix)] let text="sleep 30";
        #[cfg(windows)] let text="Start-Sleep 30";
        let id=jobs.start(text,&std::env::temp_dir(),60).unwrap();let(tx,rx)=tokio::sync::watch::channel(0);
        tx.send(1).unwrap();let output=jobs.wait_steer(&id,CancellationToken::new(),Some(rx)).await.unwrap();
        assert_eq!(output["background"],true);assert_eq!(output["done"],false);jobs.kill(&id).unwrap();
    }

    #[tokio::test]
    async fn pty_input_and_process_tree_stop() {
        let jobs=Jobs::default();
        #[cfg(unix)]
        let text="read value; printf 'reply:%s\n' \"$value\"; sleep 30";
        #[cfg(windows)]
        let text="$v=Read-Host; Write-Output (\"reply:\"+$v); Start-Sleep 30";
        let id=jobs.start(text,&std::env::temp_dir(),10).unwrap();
        jobs.input(&id,"hello\n").unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        jobs.kill(&id).unwrap();
        let output=jobs.wait(&id,CancellationToken::new()).await.unwrap();
        assert_eq!(output["done"],true);
        assert!(output["output"].as_str().unwrap().contains("hello"));
    }

    #[test]
    fn dsr_query_detection_handles_chunk_boundaries() {
        let mut matched = 0;
        assert_eq!(count_dsr_queries(b"abc\x1b[6nxyz", &mut matched), 1);
        assert_eq!(count_dsr_queries(b"split\x1b[", &mut matched), 0);
        assert_eq!(count_dsr_queries(b"6n\x1b\x1b[6n\x1b[6m", &mut matched), 2);
    }

    #[tokio::test]
    async fn foreground_echo_finishes_promptly() {
        let jobs = Jobs::default();
        let id = jobs.start("echo ling-ok", &std::env::temp_dir(), 15).unwrap();
        let output = jobs.wait(&id, CancellationToken::new()).await.unwrap();
        assert_eq!(output["done"], true);
        assert_eq!(output["timed_out"], false);
        assert!(output["output"].as_str().unwrap().contains("ling-ok"));
    }
}
