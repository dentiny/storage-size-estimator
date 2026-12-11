use std::future::Future;
use std::time::SystemTime;

use crate::{DirCache, DirMetadata, Listing, Result};

/// In-flight state of a directory whose subtree has not yet finished.
///
/// Stored in [`NodeSlab`] and freed immediately once its subtree completes.
struct DirNode {
    /// Index of the parent directory node in [`NodeSlab`] for bottom-up
    /// roll-up (`None` only for the root directory `""`).
    parent: Option<usize>,
    key: String,
    meta: DirMetadata,
    own_created_at: Option<SystemTime>,
    own_modified_at: Option<SystemTime>,
    /// Number of unfinished pending/in-flight items under this directory; used
    /// to decide when the current directory and its entire subtree have been
    /// iterated through (reaches `0`) so the node can be emitted and freed.
    remaining_children: usize,
}

#[derive(Default)]
struct NodeSlab {
    slots: Vec<Option<DirNode>>,
    free: Vec<usize>,
}

impl NodeSlab {
    fn insert(&mut self, node: DirNode) -> usize {
        match self.free.pop() {
            Some(id) => {
                self.slots[id] = Some(node);
                id
            }
            None => {
                self.slots.push(Some(node));
                self.slots.len() - 1
            }
        }
    }

    fn get_mut(&mut self, id: usize) -> &mut DirNode {
        self.slots[id].as_mut().expect("live node")
    }

    fn remove(&mut self, id: usize) -> DirNode {
        self.free.push(id);
        self.slots[id].take().expect("live node")
    }
}

pub(super) struct PendingDir {
    target_idx: usize,
    depth: usize,
    pub(super) key: String,
    pub(super) path: String,
}

fn join_key(parent_key: &str, name: &str) -> String {
    if parent_key.is_empty() {
        name.to_owned()
    } else {
        format!("{parent_key}/{name}")
    }
}

pub(super) struct WalkState {
    slab: NodeSlab,
    pub(super) stack: Vec<PendingDir>,
    max_depth: Option<usize>,
    has_cache: bool,
    pub(super) root_meta: Option<DirMetadata>,
}

impl WalkState {
    pub(super) fn new(root: String, max_depth: Option<usize>, has_cache: bool) -> Self {
        let mut slab = NodeSlab::default();
        let root_id = slab.insert(DirNode {
            parent: None,
            key: String::new(),
            meta: DirMetadata::default(),
            own_created_at: None,
            own_modified_at: None,
            remaining_children: 1,
        });
        Self {
            slab,
            stack: vec![PendingDir {
                target_idx: root_id,
                depth: 0,
                key: String::new(),
                path: root,
            }],
            max_depth,
            has_cache,
            root_meta: None,
        }
    }

    fn within_depth(&self, depth: usize) -> bool {
        self.max_depth.is_none_or(|d| depth <= d)
    }

    pub(super) fn record_listing(&mut self, dir: PendingDir, listing: Listing) -> Option<usize> {
        let within_depth = self.within_depth(dir.depth);
        let node = self.slab.get_mut(dir.target_idx);
        node.meta += listing.files;
        if within_depth {
            node.own_created_at = listing.created_at;
            node.own_modified_at = listing.modified_at;
        }
        node.remaining_children += listing.subdirs.len();
        node.remaining_children -= 1;

        let child_depth = dir.depth + 1;
        let retain_children = self.within_depth(child_depth);
        for subdir in listing.subdirs.into_iter().rev() {
            let child_key = if retain_children || self.has_cache {
                let name = subdir.rsplit('/').next().unwrap_or_default();
                join_key(&dir.key, name)
            } else {
                String::new()
            };
            let child_target = if retain_children {
                self.slab.insert(DirNode {
                    parent: Some(dir.target_idx),
                    key: child_key.clone(),
                    meta: DirMetadata::default(),
                    own_created_at: None,
                    own_modified_at: None,
                    remaining_children: 1,
                })
            } else {
                dir.target_idx
            };
            self.stack.push(PendingDir {
                target_idx: child_target,
                depth: child_depth,
                key: child_key,
                path: subdir,
            });
        }

        (self.slab.get_mut(dir.target_idx).remaining_children == 0).then_some(dir.target_idx)
    }

    pub(super) async fn record_cached<F, Fut>(
        &mut self,
        dir: PendingDir,
        cached: DirMetadata,
        cache: Option<&dyn DirCache>,
        on_dir: &mut F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(String, DirMetadata) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let within_depth = self.within_depth(dir.depth);
        let node = self.slab.get_mut(dir.target_idx);
        node.meta += cached;
        if within_depth {
            node.own_created_at = cached.created_at;
            node.own_modified_at = cached.modified_at;
        }
        node.remaining_children -= 1;
        let ready = (node.remaining_children == 0).then_some(dir.target_idx);

        if within_depth && let Some(cache) = cache {
            for (desc_key, desc_meta) in cache.descendants(&dir.key, self.max_depth) {
                on_dir(desc_key, desc_meta).await?;
            }
        }
        Ok(ready)
    }

    pub(super) async fn propagate_up<F, Fut>(&mut self, mut id: usize, on_dir: &mut F) -> Result<()>
    where
        F: FnMut(String, DirMetadata) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        loop {
            let node = self.slab.remove(id);
            let raw_meta = node.meta;
            let mut final_meta = raw_meta;
            final_meta.created_at = node.own_created_at.or(final_meta.created_at);
            final_meta.modified_at = node.own_modified_at.or(final_meta.modified_at);
            on_dir(node.key, final_meta).await?;

            match node.parent {
                Some(p) => {
                    let parent = self.slab.get_mut(p);
                    parent.meta += raw_meta;
                    parent.remaining_children -= 1;
                    if parent.remaining_children > 0 {
                        break;
                    }
                    id = p;
                }
                None => {
                    self.root_meta = Some(final_meta);
                    break;
                }
            }
        }
        Ok(())
    }
}
