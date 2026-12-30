//! Alone in its process: the signal it sends reaches every test that runs beside it.

use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use caih::proc::{SignalGuard, pending_signal};
use caio::StateLock;

#[test]
fn a_signal_does_not_end_the_wait_for_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().to_path_buf();
    let _caught = SignalGuard::install().unwrap();
    let held = StateLock::acquire(&state).unwrap();

    let (tell, told) = mpsc::channel();
    let waits = thread::spawn(move || {
        tell.send(std::fs::read_link("/proc/thread-self").unwrap())
            .unwrap();
        StateLock::acquire(&state).map(drop)
    });
    let thread = told.recv().unwrap();
    // The number of a thread instead of the process: the signal goes to the one that waits.
    let thread = thread.file_name().unwrap();
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(20));
        let sent = Command::new("kill").arg("-INT").arg(thread).status();
        assert!(sent.unwrap().success());
    }
    assert_ne!(pending_signal(), 0);
    assert!(!waits.is_finished());
    drop(held);
    waits.join().unwrap().unwrap();
}
