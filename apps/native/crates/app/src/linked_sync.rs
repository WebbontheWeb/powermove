//! One cancellable worker per open document. FSEvents callbacks only enqueue.
use pm_builtins::linked_folders::{self as linked, Approved, Tree};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
#[derive(Default)]
pub struct Sync {
    key: Option<(u64, Vec<(String, std::path::PathBuf)>)>,
    cancel: Option<Arc<AtomicBool>>,
    changed: Arc<AtomicU64>,
    errors: Arc<std::sync::Mutex<Vec<String>>>,
    seen: u64,
    folders: Option<pm_model::Node>,
    document: u64,
    /// The runtime the worker writes through. Opening a project replaces the
    /// window's runtime after its document is published, and a worker left on
    /// the old one, which belongs to another project, can write nothing.
    /// Weak: it keeps the address from being reused, not the runtime alive.
    runtime: Weak<pm_builtins::Builtins>,
    /// Folders the worker waits to be allowed to follow.
    waiting: Arc<std::sync::Mutex<Vec<std::path::PathBuf>>>,
    /// Those the person was asked about since the project was opened.
    asked: BTreeSet<std::path::PathBuf>,
    /// A question is showing.
    asking: bool,
}
impl Drop for Sync {
    fn drop(&mut self) {
        if let Some(c) = &self.cancel {
            c.store(true, Ordering::Release);
        }
    }
}
impl Sync {
    pub fn update(
        &mut self,
        p: &pm_kernel::Published,
        runtime: Arc<pm_builtins::Builtins>,
        profile: &std::path::Path,
    ) -> bool {
        let folders = p.snapshot.root().and_then(|r| r.get("assetFolders"));
        let same = match (
            self.folders.as_ref().map(pm_model::Node::kind),
            folders.map(pm_model::Node::kind),
        ) {
            (Some(pm_model::NodeKind::Object(a)), Some(pm_model::NodeKind::Object(b))) => {
                Arc::ptr_eq(a, b)
            }
            (None, None) => true,
            _ => false,
        };
        let same_runtime = std::ptr::eq(self.runtime.as_ptr(), Arc::as_ptr(&runtime));
        if same && same_runtime && self.document == p.snapshot.doc_id {
            let now = self.changed.load(Ordering::Acquire);
            let changed = now != self.seen;
            self.seen = now;
            return changed;
        }
        // Another project, or this one opened again, asks for itself.
        if self.document != 0 && self.document != p.snapshot.doc_id {
            self.asked.clear();
        }
        self.folders = folders.cloned();
        self.document = p.snapshot.doc_id;
        self.runtime = Arc::downgrade(&runtime);
        let project = serde_json::json!({"assetFolders": folders.map(|n| serde_json::from_str::<serde_json::Value>(&pm_model::json::to_canonical_string(&n.to_value())).unwrap_or_default())});
        let roots = linked::roots(&project);
        let key = (p.snapshot.doc_id, roots.clone());
        if !same_runtime || self.key.as_ref() != Some(&key) {
            if let Some(c) = self.cancel.take() {
                c.store(true, Ordering::Release);
            }
            self.key = Some(key);
            let cancel = Arc::new(AtomicBool::new(false));
            self.cancel = Some(cancel.clone());
            let changed = self.changed.clone();
            let errors = self.errors.clone();
            // A new list: the last worker may still be adding to its own.
            self.waiting = Default::default();
            let waiting = self.waiting.clone();
            let profile = profile.to_owned();
            let document = p.snapshot.doc_id;
            if roots.is_empty() {
                runtime.update_folder_sync(Default::default());
            }
            if !roots.is_empty() {
                std::thread::spawn(move || {
                    let (tx, rx) = std::sync::mpsc::channel();
                    let paths: Vec<_> = roots.iter().map(|(_, p)| p.clone()).collect();
                    let attach = || {
                        let tx = tx.clone();
                        linked::watch::Watch::new(&paths, 0.3, move |events| {
                            let _ = tx.send(events);
                        })
                    };
                    let mut watcher = attach();
                    let handles: BTreeMap<_, _> = roots
                        .iter()
                        .filter_map(|(id, path)| {
                            std::fs::File::open(path).ok().map(|f| (id.clone(), f))
                        })
                        .collect();
                    let mut approved = Approved::read(&profile);
                    let mut followed = BTreeSet::new();
                    let mut trees: BTreeMap<String, Tree> = BTreeMap::new();
                    let mut reported = std::collections::BTreeSet::new();
                    let mut events: Option<Vec<linked::watch::Event>> = None;
                    loop {
                        if cancel.load(Ordering::Acquire) {
                            break;
                        }
                        let mut states = BTreeMap::new();
                        for (id, path) in &roots {
                            states.insert(id.clone(), pm_panel_media::FolderSync::Syncing);
                            let _ = path;
                        }
                        changed.fetch_add(1, Ordering::Release);
                        runtime.update_folder_sync(states);
                        if watcher.is_none() {
                            watcher = attach();
                        }
                        let mut retry = watcher.is_none();
                        let mut states = BTreeMap::new();
                        for (id, original_path) in &roots {
                            let relocated = handles
                                .get(id)
                                .and_then(directory_path)
                                .filter(|p| p.is_dir());
                            let path = relocated.as_ref().unwrap_or(original_path);
                            // A folder nobody here chose is not read.
                            if let Ok(real) = path.canonicalize() {
                                if !approved.allows(&real) {
                                    if !followed.contains(id) {
                                        if let Ok(mut waiting) = waiting.lock()
                                            && !waiting.contains(&real)
                                        {
                                            waiting.push(real);
                                        }
                                        states.insert(
                                            id.clone(),
                                            pm_panel_media::FolderSync::NotFollowed,
                                        );
                                        continue;
                                    }
                                    // One it follows, moved in Finder.
                                    match Approved::add(&profile, &[real]) {
                                        Ok(now) => approved = now,
                                        Err(error) => {
                                            eprintln!("A moved folder was not recorded: {error}")
                                        }
                                    }
                                }
                                followed.insert(id.clone());
                            }
                            let tree = match (&events, trees.get_mut(id)) {
                                (Some(events), Some(tree)) if tree.root == *path => {
                                    match linked::dirty_dirs(path, events) {
                                        Some(dirs) => {
                                            tree.refresh(&dirs);
                                            Some(tree.clone())
                                        }
                                        None => Tree::scan(path),
                                    }
                                }
                                _ => Tree::scan(path),
                            };
                            let found = tree.as_ref().is_some_and(|t| t.dirs.contains_key(path));
                            let mut busy = false;
                            if let Some(tree) = tree {
                                match runtime.sync_linked(document, id, &tree, &cancel) {
                                    Ok(done) => {
                                        for (file, error) in done.failed {
                                            let message = format!("{file}: {error}");
                                            if reported.insert(message.clone()) {
                                                if let Ok(mut pending) = errors.lock() {
                                                    pending.push(message);
                                                }
                                            }
                                        }
                                    }
                                    Err(_) => busy = true,
                                }
                                retry |= busy;
                                trees.insert(id.clone(), tree);
                            }
                            retry |= !found;
                            states.insert(
                                id.clone(),
                                if !found {
                                    pm_panel_media::FolderSync::NotFound
                                } else if busy {
                                    pm_panel_media::FolderSync::Syncing
                                } else {
                                    pm_panel_media::FolderSync::Synced
                                },
                            );
                        }
                        if cancel.load(Ordering::Acquire) {
                            return;
                        }
                        changed.fetch_add(1, Ordering::Release);
                        runtime.update_folder_sync(states);
                        let deadline = std::time::Instant::now() + Duration::from_secs(2);
                        let first = loop {
                            if cancel.load(Ordering::Acquire) {
                                return;
                            }
                            if retry && std::time::Instant::now() >= deadline {
                                break vec![(std::path::PathBuf::new(), linked::watch::MUST_SCAN)];
                            }
                            if let Ok(e) = rx.recv_timeout(Duration::from_millis(100)) {
                                break e;
                            }
                        };
                        let mut batch = first;
                        while let Ok(e) = rx.recv_timeout(Duration::from_millis(300)) {
                            batch.extend(e);
                            if cancel.load(Ordering::Acquire) {
                                return;
                            }
                        }
                        events = Some(batch);
                    }
                });
            }
        }
        let now = self.changed.load(Ordering::Acquire);
        let changed = now != self.seen;
        self.seen = now;
        changed
    }

    /// The folders to ask the person about now, each once, and no more than
    /// one question can show: an answer covers only what it named.
    fn to_ask(&mut self) -> Vec<std::path::PathBuf> {
        if self.asking {
            return vec![];
        }
        let waiting = self.waiting.lock().map(|w| w.clone()).unwrap_or_default();
        let new: Vec<_> = waiting
            .into_iter()
            .filter(|folder| !self.asked.contains(folder))
            .take(ASKED_AT_ONCE)
            .collect();
        self.asked.extend(new.iter().cloned());
        self.asking = !new.is_empty();
        new
    }

    /// Starts again at the next [`update`](Self::update), with what the
    /// person has allowed by then.
    fn restart(&mut self) {
        self.key = None;
        self.document = 0;
    }
}

const ASKED_AT_ONCE: usize = 5;

/// The question before a project follows folders that were not linked on this
/// Mac. True: Follow. The project's name is someone else's words: it can't
/// pass for a line of the question.
fn follow_alert(project: &str, folders: &[std::path::PathBuf]) -> crate::alert::Alert<bool> {
    use crate::alert::{Alert, Button};
    let plain = |text: &str| -> String {
        let breaks = |c: char| c.is_control() || matches!(c, '\u{2028}'..='\u{202e}');
        text.replace(breaks, " ")
    };
    let project: String = plain(project).chars().take(80).collect();
    let (title, them) = match folders.len() {
        1 => ("Follow this folder?".to_owned(), "it"),
        n => (format!("Follow these {n} folders?"), "them"),
    };
    let list: Vec<_> = folders
        .iter()
        .map(|folder| plain(&folder.to_string_lossy()))
        .collect();
    Alert::new(
        title,
        format!(
            "“{project}” is linked to:\n{}\n\nIf you follow {them}, every video, image, sound and \
             3D model inside is added to the project, and so are new ones. If someone sent you \
             this project, follow only folders you expect to see here.",
            list.join("\n")
        ),
        vec![
            Button::new("Not Now", false).default().cancel(),
            Button::new("Follow", true),
        ],
    )
}

/// An open directory descriptor follows Finder renames and moves on its volume.
fn directory_path(file: &std::fs::File) -> Option<std::path::PathBuf> {
    use std::os::fd::AsRawFd;
    let mut bytes = [0u8; 1024];
    // SAFETY: F_GETPATH writes at most MAXPATHLEN bytes to this live buffer.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETPATH, bytes.as_mut_ptr()) } != 0 {
        return None;
    }
    let end = bytes.iter().position(|b| *b == 0)?;
    use std::os::unix::ffi::OsStringExt;
    Some(std::ffi::OsString::from_vec(bytes[..end].to_vec()).into())
}

#[cfg(test)]
mod tests {
    #[test]
    fn directory_handle_follows_a_finder_move() {
        let dir = tempfile::tempdir().unwrap();
        let before = dir.path().join("Before");
        std::fs::create_dir(&before).unwrap();
        let handle = std::fs::File::open(&before).unwrap();
        let after = dir.path().join("After");
        std::fs::rename(&before, &after).unwrap();
        assert_eq!(
            super::directory_path(&handle),
            Some(after.canonicalize().unwrap())
        );
    }
}

impl crate::session::Controller {
    pub(crate) fn poll_linked_sync(&mut self, cx: &mut gpui::Context<Self>) {
        let (Some(session), Some(runtime)) = (&self.session, self.builtins.runtime.clone()) else {
            return;
        };
        let Some(p) = self.kernel.published(&session.project) else {
            return;
        };
        let changed = self.linked_sync.update(&p, runtime, &self.profile);
        let folders = self.linked_sync.to_ask();
        if !folders.is_empty() {
            self.ask_to_follow(&p, folders, cx);
        }
        if let Ok(mut pending) = self.linked_sync.errors.lock() {
            for message in pending.drain(..) {
                self.errors.borrow_mut().push("Import", &message);
                self.message = message;
            }
        }
        if changed {
            self.media_refresh.retry();
            self.refresh_media(cx);
            self.update_builtins(cx);
        }
    }

    fn ask_to_follow(
        &mut self,
        p: &pm_kernel::Published,
        folders: Vec<std::path::PathBuf>,
        cx: &mut gpui::Context<Self>,
    ) {
        let name = p.snapshot.root().and_then(|r| r.get("name"));
        let name = name.and_then(crate::node_string).unwrap_or("This project");
        let answer = follow_alert(name, &folders).background_sheet(&self.host.borrow().window, cx);
        let profile = self.profile.clone();
        cx.spawn(async move |this, cx| {
            let follow = answer.recv().await == Ok(Some(true));
            let added = if follow {
                cx.background_executor()
                    .spawn(async move { Approved::add(&profile, &folders).map(drop) })
                    .await
            } else {
                Ok(())
            };
            let _ = this.update(cx, |v, cx| {
                if let Err(error) = added {
                    v.message = format!("The folder can’t be followed: {error}");
                    v.errors.borrow_mut().push("Import", &v.message);
                }
                v.linked_sync.asking = false;
                if follow {
                    v.linked_sync.restart();
                }
                v.poll_linked_sync(cx);
            });
        })
        .detach();
    }
}

#[cfg(test)]
mod worker_tests {
    use super::*;
    #[test]
    fn watcher_worker_reports_deletion_without_removing_the_asset() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("Finder");
        std::fs::create_dir(&root).unwrap();
        let file = root.join("still.png");
        std::fs::write(
            &file,
            crate::mcp_services::png(&[12, 34, 56, 255], 1, 1).unwrap(),
        )
        .unwrap();
        let tree = Tree::scan(&root).unwrap();
        let s = tree.dirs[&root];
        let desk = crate::parity_tests::Desk::new(
            serde_json::json!({"id":"p","compId":"c","w":64,"h":64,"fps":30,"dur":1,"layers":[],"assets":{},"assetFolders":{"f_root":{"id":"f_root","name":"Finder","parent":null,"link":{"path":root.to_string_lossy(),"ino":s.ino,"dev":s.dev}}}}),
        );
        let runtime = Arc::new(
            pm_builtins::Builtins::new(desk.kernel(), &desk.session.project, || {}).unwrap(),
        );
        runtime
            .sync_linked(
                desk.published().snapshot.doc_id,
                "f_root",
                &tree,
                &AtomicBool::new(false),
            )
            .unwrap();
        let mut sync = Sync::default();
        Approved::add(dir.path(), &[root.clone()]).unwrap();
        sync.update(&desk.published(), runtime.clone(), dir.path());
        let wait = |minimum| {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while sync.changed.load(Ordering::Acquire) < minimum {
                assert!(
                    std::time::Instant::now() < deadline,
                    "watcher worker timed out"
                );
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        wait(2);
        let before = sync.changed.load(Ordering::Acquire);
        let history = desk.published().history.entries;
        std::fs::remove_file(file).unwrap();
        wait(before + 2);
        assert!(sync.update(&desk.published(), runtime.clone(), dir.path()));
        assert_eq!(desk.published().history.entries, history);
        let value = desk.published().snapshot.document.to_value().unwrap();
        assert_eq!(value.get("assets").unwrap().as_object().unwrap().len(), 1);
        drop(sync);
        runtime.close();
    }

    /// Opening a project publishes its document while the window still has the
    /// runtime of what was open before (Home's, or another project's).
    #[test]
    fn a_reopened_project_follows_its_folder_through_the_windows_new_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("Finder");
        std::fs::create_dir(&root).unwrap();
        let (before, after) = (root.join("before.png"), root.join("after.png"));
        std::fs::write(
            &before,
            crate::mcp_services::png(&[12, 34, 56, 255], 1, 1).unwrap(),
        )
        .unwrap();
        let tree = Tree::scan(&root).unwrap();
        let s = tree.dirs[&root];
        let desk = crate::parity_tests::Desk::new(
            serde_json::json!({"id":"p","compId":"c","w":64,"h":64,"fps":30,"dur":1,"layers":[],"assets":{},"assetFolders":{"f_root":{"id":"f_root","name":"Finder","parent":null,"link":{"path":root.to_string_lossy(),"ino":s.ino,"dev":s.dev}}}}),
        );
        let home = crate::parity_tests::Desk::new(
            serde_json::json!({"id":"home","compId":"c","w":64,"h":64,"fps":30,"dur":1,"layers":[],"assets":{}}),
        );
        let runtime = Arc::new(
            pm_builtins::Builtins::new(desk.kernel(), &desk.session.project, || {}).unwrap(),
        );
        let old = Arc::new(
            pm_builtins::Builtins::new(home.kernel(), &home.session.project, || {}).unwrap(),
        );
        runtime
            .sync_linked(
                desk.published().snapshot.doc_id,
                "f_root",
                &tree,
                &AtomicBool::new(false),
            )
            .unwrap();
        // Renamed while the project was closed.
        std::fs::rename(&before, &after).unwrap();
        let mut sync = Sync::default();
        Approved::add(dir.path(), &[root.clone()]).unwrap();
        sync.update(&desk.published(), old.clone(), dir.path());
        sync.update(&desk.published(), runtime.clone(), dir.path());
        let read = || {
            let value = desk.published().snapshot.document.to_value().unwrap();
            let assets = value.get("assets").unwrap().as_object().unwrap();
            assets
                .iter()
                .map(|(_, a)| a.get("sourcePath").unwrap().as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while read() != [after.to_string_lossy()] {
            assert!(
                std::time::Instant::now() < deadline,
                "the rename was not followed: {:?}",
                read()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        // The same runtime again keeps its worker.
        let cancel = sync.cancel.clone().unwrap();
        sync.update(&desk.published(), runtime.clone(), dir.path());
        assert!(!cancel.load(Ordering::Acquire));
        drop(sync);
        old.close();
        runtime.close();
    }

    /// A received project can name any folder of this Mac.
    #[test]
    fn a_folder_nobody_here_chose_is_followed_only_once_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("Private");
        std::fs::create_dir(&root).unwrap();
        let picture = crate::mcp_services::png(&[12, 34, 56, 255], 1, 1).unwrap();
        std::fs::write(root.join("private.png"), &picture).unwrap();
        // Named through its parent, as a path that only looks approved.
        let named = root.join("../Private");
        let desk = crate::parity_tests::Desk::new(
            serde_json::json!({"id":"p","compId":"c","w":64,"h":64,"fps":30,"dur":1,"layers":[],"assets":{},"assetFolders":{"f_root":{"id":"f_root","name":"Finder","parent":null,"link":{"path":named.to_string_lossy()}}}}),
        );
        let runtime = Arc::new(
            pm_builtins::Builtins::new(desk.kernel(), &desk.session.project, || {}).unwrap(),
        );
        let assets = || {
            let value = desk.published().snapshot.document.to_value().unwrap();
            value.get("assets").unwrap().as_object().unwrap().len()
        };
        let until = |what: &str, done: &mut dyn FnMut() -> bool| {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !done() {
                assert!(std::time::Instant::now() < deadline, "{what}");
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        let mut sync = Sync::default();
        sync.update(&desk.published(), runtime.clone(), dir.path());
        let mut asked = vec![];
        until("nobody was asked", &mut || {
            asked = sync.to_ask();
            !asked.is_empty()
        });
        assert_eq!(asked, [root.clone()]);
        // A change inside is not read either, and the question comes once.
        std::fs::write(root.join("second.png"), &picture).unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        sync.update(&desk.published(), runtime.clone(), dir.path());
        assert!(sync.to_ask().is_empty());
        assert_eq!(assets(), 0);
        Approved::add(dir.path(), &asked).unwrap();
        sync.restart();
        sync.update(&desk.published(), runtime.clone(), dir.path());
        until("the allowed folder was not followed", &mut || assets() == 2);
        drop(sync);
        runtime.close();
    }

    #[test]
    fn the_question_names_the_project_and_its_folders() {
        let folders: Vec<_> = (0..ASKED_AT_ONCE)
            .map(|n| format!("/synthetic/{n}").into())
            .collect();
        let alert = follow_alert("Received\n/synthetic/harmless", &folders);
        assert_eq!(alert.message, "Follow these 5 folders?");
        let first = "“Received /synthetic/harmless” is linked to:\n/synthetic/0\n";
        assert!(alert.informative.starts_with(first));
        for folder in &folders {
            assert!(alert.informative.contains(&*folder.to_string_lossy()));
        }
        assert_eq!(alert.labels(), ["Not Now", "Follow"]);
        assert!(alert.buttons[0].default, "Return follows nothing");
    }

    #[test]
    fn an_answer_covers_only_the_folders_it_named() {
        let named = |n: std::ops::Range<usize>| -> Vec<std::path::PathBuf> {
            n.map(|n| format!("/synthetic/{n}").into()).collect()
        };
        let mut sync = Sync::default();
        *sync.waiting.lock().unwrap() = named(0..7);
        assert_eq!(sync.to_ask(), named(0..5));
        assert!(sync.to_ask().is_empty(), "one question at a time");
        sync.asking = false;
        assert_eq!(sync.to_ask(), named(5..7));
        sync.asking = false;
        assert!(sync.to_ask().is_empty(), "each folder once");
    }
}
