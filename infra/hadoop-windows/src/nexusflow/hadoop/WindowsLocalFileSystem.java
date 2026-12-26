package nexusflow.hadoop;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * Local file system for running Spark on Windows without Hadoop's native helpers (winutils.exe).
 *
 * <p>Hadoop's local file system shells out to winutils.exe only to read and set POSIX permissions
 * and owners, which have no meaning on NTFS. This class makes those operations no-ops and builds
 * file statuses from java.io.File, so every other operation (create, rename, delete, list) keeps
 * Hadoop's normal Java implementation. Enabled with
 * {@code spark.hadoop.fs.file.impl=nexusflow.hadoop.WindowsLocalFileSystem}.
 */
public class WindowsLocalFileSystem extends LocalFileSystem {

    public WindowsLocalFileSystem() {
        super(new Raw());
    }

    public static class Raw extends RawLocalFileSystem {
        private static final FsPermission DIR = new FsPermission((short) 0755);
        private static final FsPermission FILE = new FsPermission((short) 0644);

        @Override
        public void setPermission(Path p, FsPermission permission) {
            // NTFS has no POSIX permissions; Hadoop would call winutils.exe here.
        }

        @Override
        public void setOwner(Path p, String username, String groupname) {
            // As above: no POSIX owners on NTFS.
        }

        private FileStatus status(File file, Path path) {
            String user = System.getProperty("user.name");
            return new FileStatus(file.isDirectory() ? 0 : file.length(), file.isDirectory(), 1,
                    getDefaultBlockSize(path), file.lastModified(), file.lastModified(),
                    file.isDirectory() ? DIR : FILE, user, user,
                    path.makeQualified(getUri(), getWorkingDirectory()));
        }

        @Override
        public FileStatus getFileStatus(Path f) throws IOException {
            File file = pathToFile(f);
            if (!file.exists()) {
                throw new FileNotFoundException("File " + f + " does not exist");
            }
            return status(file, f);
        }

        @Override
        public FileStatus[] listStatus(Path f) throws IOException {
            File file = pathToFile(f);
            if (!file.exists()) {
                throw new FileNotFoundException("File " + f + " does not exist");
            }
            if (!file.isDirectory()) {
                return new FileStatus[] {status(file, f)};
            }
            String[] names = file.list();
            if (names == null) {
                throw new IOException("Could not list " + f);
            }
            List<FileStatus> out = new ArrayList<>(names.length);
            for (String name : names) {
                File child = new File(file, name);
                if (child.exists()) { // a file may be renamed away between list() and here
                    out.add(status(child, new Path(f, name)));
                }
            }
            return out.toArray(new FileStatus[0]);
        }

        @Override
        public boolean supportsSymlinks() {
            return false; // symlink status lookups would also need winutils
        }
    }
}
