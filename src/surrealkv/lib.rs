//! Private Node-API bridge. JS owns the serial queue and final write overlay.
//! Each opened directory is exclusively locked by SurrealKV.
use napi::bindgen_prelude::{Buffer, Error, Result};
use napi_derive::napi;
use std::sync::Mutex;
use surrealkv::{Durability, LSMIterator, Transaction, Tree, TreeBuilder};

fn failure(error: surrealkv::Error) -> Error {
    Error::from_reason(error.to_string())
}

#[napi]
pub struct NativeStore {
    tree: Tree,
    active: Mutex<Option<Transaction>>,
}

#[napi]
pub async fn open_tree(path: String) -> Result<NativeStore> {
    let tree = TreeBuilder::new()
        .with_path(path.into())
        .build_async()
        .await
        .map_err(failure)?;
    Ok(NativeStore {
        tree,
        active: Mutex::new(None),
    })
}

impl NativeStore {
    fn slot(&self) -> Result<std::sync::MutexGuard<'_, Option<Transaction>>> {
        self.active
            .lock()
            .map_err(|_| Error::from_reason("Invalid transaction state"))
    }
}

fn closed() -> Error {
    Error::from_reason("No active transaction")
}

#[napi]
impl NativeStore {
    #[napi]
    pub fn begin(&self) -> Result<()> {
        let mut slot = self.slot()?;
        if slot.is_some() {
            return Err(Error::from_reason("Already in a transaction"));
        }
        let mut tx = self.tree.begin().map_err(failure)?;
        tx.set_durability(Durability::Immediate);
        *slot = Some(tx);
        Ok(())
    }

    #[napi]
    pub fn read_many(&self, keys: Vec<Buffer>) -> Result<Vec<Option<Buffer>>> {
        let keys: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
        let slot = self.slot()?;
        let values = slot
            .as_ref()
            .ok_or_else(closed)?
            .get_many(&keys)
            .map_err(failure)?;
        Ok(values.into_iter().map(|v| v.map(Buffer::from)).collect())
    }

    // Flat key/value pairs, in byte order. Stop the iterator at the page boundary.
    #[napi]
    pub fn scan(&self, start: Buffer, end: Buffer, limit: f64) -> Result<Vec<Buffer>> {
        let slot = self.slot()?;
        let tx = slot.as_ref().ok_or_else(closed)?;
        let mut cursor = tx.range(start.as_ref(), end.as_ref()).map_err(failure)?;
        let mut rows = Vec::new();
        let mut valid = cursor.seek_first().map_err(failure)?;
        while valid && rows.len() / 2 < limit as usize {
            rows.push(cursor.key().user_key().to_vec().into());
            rows.push(cursor.value().map_err(failure)?.into());
            if rows.len() / 2 == limit as usize {
                break;
            }
            valid = cursor.next().map_err(failure)?;
        }
        Ok(rows)
    }

    #[napi]
    pub fn apply(&self, keys: Vec<Buffer>, values: Vec<Option<Buffer>>) -> Result<()> {
        if keys.len() != values.len() {
            return Err(Error::from_reason("Mismatched batch lengths"));
        }
        let mut slot = self.slot()?;
        let tx = slot.as_mut().ok_or_else(closed)?;
        for (key, value) in keys.iter().zip(values) {
            match value {
                Some(v) => tx.set(key.as_ref(), v.as_ref()),
                None => tx.delete(key.as_ref()),
            }
            .map_err(failure)?;
        }
        Ok(())
    }

    #[napi]
    pub fn rollback(&self) -> Result<()> {
        self.slot()?.take();
        Ok(())
    }

    #[napi]
    pub async fn commit(&self) -> Result<()> {
        let mut tx = self.slot()?.take().ok_or_else(closed)?;
        tx.commit().await.map_err(failure)
    }

    #[napi]
    pub async fn close(&self) -> Result<()> {
        self.tree.close().await.map_err(failure)
    }
}
