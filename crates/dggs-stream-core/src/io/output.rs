//! Output files that appear only once they are complete.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use tempfile::NamedTempFile;

/// A file written under a temporary name next to its destination and moved there by
/// [`Self::publish`], so readers never see part of it and a failed write leaves an earlier
/// file alone.
///
/// The result is what writing the destination in place would give: a symbolic link keeps
/// pointing to its target, which is replaced; an existing file keeps its permissions and group and must
/// be writable; and a new file gets the default permissions (on Unix, subject to the umask).
pub struct OutputFile {
    temp: NamedTempFile,
    target: PathBuf,
    /// The file being replaced.
    existing: Option<fs::Metadata>,
}

impl OutputFile {
    /// Start the replacement of `path`, creating its directory if needed. A `path` that
    /// exists and is not a regular file is an error.
    pub fn create(path: &Path) -> io::Result<Self> {
        let target = link_target(path)?;
        let existing = match fs::metadata(&target) {
            Ok(m) if !m.is_file() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("output path {path:?} is not a regular file"),
                ))
            }
            Ok(m) => {
                // The same write permission as an in-place open, without truncation.
                File::options().write(true).open(&target)?;
                Some(m)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut builder = tempfile::Builder::new();
        builder.prefix(".dggs-stream-");
        #[cfg(unix)]
        if existing.is_none() {
            use std::os::unix::fs::PermissionsExt;
            // As `File::create` does; temporary files are private otherwise.
            builder.permissions(fs::Permissions::from_mode(0o666));
        }
        Ok(Self {
            temp: builder.tempfile_in(parent)?,
            target,
            existing,
        })
    }

    /// The temporary file.
    pub fn as_file_mut(&mut self) -> &mut File {
        self.temp.as_file_mut()
    }

    /// Another handle on the temporary file, with its own position.
    pub fn reopen(&self) -> io::Result<File> {
        self.temp.reopen()
    }

    /// Move the finished file to its destination.
    pub fn publish(self) -> io::Result<()> {
        if let Some(existing) = self.existing {
            #[cfg(not(unix))]
            let permissions = existing.permissions();
            #[cfg(unix)]
            let permissions = {
                use std::os::unix::fs::{fchown, MetadataExt, PermissionsExt};
                let mut mode = existing.mode() & 0o777;
                let file = self.temp.as_file();
                // The group's permissions are for the file's own group. Where the new file
                // cannot have it, its group gets none.
                if file.metadata()?.gid() != existing.gid()
                    && fchown(file, None, Some(existing.gid())).is_err()
                {
                    mode &= !0o070;
                }
                fs::Permissions::from_mode(mode)
            };
            self.temp.as_file().set_permissions(permissions)?;
        }
        self.temp.persist(&self.target).map_err(|e| e.error)?;
        Ok(())
    }
}

/// The file that writing to `path` would write: the end of its chain of symbolic links,
/// which need not exist yet.
pub fn link_target(path: &Path) -> io::Result<PathBuf> {
    let mut target = path.to_path_buf();
    for _ in 0..40 {
        match fs::symlink_metadata(&target) {
            Ok(m) if m.is_symlink() => {
                let link = fs::read_link(&target)?;
                target.set_file_name(link);
            }
            Ok(_) => return Ok(target),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(target),
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::other("too many symbolic links in output path"))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::{chown, symlink, MetadataExt, PermissionsExt};

    fn write(path: &Path, text: &str) -> io::Result<()> {
        let mut file = OutputFile::create(path)?;
        file.as_file_mut().write_all(text.as_bytes())?;
        file.publish()
    }

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn replaces_files_as_writing_in_place_would() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);

        // The umask is whatever the process has: compare with an ordinary new file.
        File::create(at("ordinary")).unwrap();
        write(&at("sub/new"), "a").unwrap();
        assert_eq!(mode(&at("sub/new")), mode(&at("ordinary")));

        fs::write(at("shared"), "old").unwrap();
        fs::set_permissions(at("shared"), fs::Permissions::from_mode(0o664)).unwrap();
        symlink("shared", at("link")).unwrap();
        write(&at("link"), "new").unwrap();
        assert_eq!(fs::read_to_string(at("shared")).unwrap(), "new");
        assert_eq!(mode(&at("shared")), 0o664);
        assert!(fs::symlink_metadata(at("link")).unwrap().is_symlink());

        // The group stays too; only a privileged process can give a file to any group.
        let gid = |name: &str| fs::metadata(at(name)).unwrap().gid();
        if chown(at("shared"), None, Some(gid("shared") + 1)).is_ok() {
            let group = gid("shared");
            write(&at("shared"), "new").unwrap();
            assert_eq!((gid("shared"), mode(&at("shared"))), (group, 0o664));
        }

        // A link to a file that does not exist yet, and one to itself.
        symlink("later", at("dangling")).unwrap();
        write(&at("dangling"), "x").unwrap();
        assert_eq!(fs::read_to_string(at("later")).unwrap(), "x");
        symlink("loop", at("loop")).unwrap();
        assert!(write(&at("loop"), "x").is_err());

        // Dropped without publishing: nothing changes and nothing is left behind.
        let entries = || fs::read_dir(dir.path()).unwrap().count();
        let before = entries();
        drop(OutputFile::create(&at("shared")).unwrap());
        assert_eq!(fs::read_to_string(at("shared")).unwrap(), "new");
        assert_eq!(entries(), before);
        assert!(OutputFile::create(dir.path()).is_err());
    }
}
