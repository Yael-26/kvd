/* תהליך הניהול של KVD: אתחול השירות, חלוקת חיבורים ופיקוח על Workers. */
#define _GNU_SOURCE

#include <limits.h>
#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <poll.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <errno.h>
#include <sys/wait.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/signalfd.h>
#include <pthread.h>
#include <stdint.h>
#include <sys/types.h>
#include "pidfile.h"
#include "worker_protocol.h"
#include "unix_socket.h"
#include "shared_memory.h"

// נתיב ה-Unix Domain Socket של השרת
#define KVD_SOCKET_PATH "/tmp/kvd.sock"

// מספר ה-Workers שהשרת אמור לנהל
#define MAX_WORKERS 3

// מספר הפעמים המרבי שמותר להפעיל מחדש כל Worker
// ההפעלה הראשונית אינה נחשבת לניסיון Restart
#define MAX_RESTARTS 5

int send_client_fd(
    int worker_ipc_fd,
    int client_fd,
    uint32_t worker_id,
    pid_t client_pid
);
int select_worker(
    const pid_t workers[],
    const int worker_ipc_fds[],
    const int worker_ready[],
    const int worker_disabled[],
    const int worker_connections[]
);
// שחרור מסודר של משאבי ה-Master, גם בכשל אתחול וגם בכיבוי רגיל.
static void cleanup(
    int pidfile_fd,
    int signal_fd,
    int listening_fd,
    int shm_fd,
    void *shm_map,
    int mutex_initialized,
    int shm_created,
    pid_t workers[MAX_WORKERS],
    int worker_ipc_fds[MAX_WORKERS]
);

// הצהרה על פונקציה ליצירת Worker חדש
static pid_t start_worker(
    int worker_index,
    int pidfile_fd,
    int shm_fd,
    uint64_t hash_table_offset,
    const int worker_ipc_fds[MAX_WORKERS],
    int *master_ipc_fd,
    int signal_fd,
    const char *worker_path
);

/* מאתחלת את הדימון, מנהלת את משאבי השרת ומטפלת באירועי תהליכים וחיבורים. */
int main(int argc, char *argv[])
{
    (void)argc;
    char master_path[PATH_MAX];

    if (realpath(argv[0], master_path) == NULL) {
        perror("realpath master");
        exit(EXIT_FAILURE);
    }

    char worker_path[PATH_MAX];

    strcpy(worker_path, master_path);

    char *last_slash = strrchr(worker_path, '/');

    if (last_slash == NULL) {
        fprintf(stderr, "Invalid master executable path\n");
        exit(EXIT_FAILURE);
    }

    size_t directory_length = (size_t)(last_slash - worker_path) + 1;

    int written = snprintf(
        last_slash + 1,
        sizeof(worker_path) - directory_length,
        "%s",
        "kvd-worker"
    );

    if (written < 0 || (size_t)written >= sizeof(worker_path) - directory_length) {
        fprintf(stderr, "Worker executable path is too long\n");
        exit(EXIT_FAILURE);
    }
    // הודעה ראשונית לפני יצירת תהליך הדימון
    printf("kvd: master\n");
    fflush(stdout);

    // יצירת תהליך בן שישמש כ-Master
    pid_t m_pid = fork();

    if (m_pid == -1) {
        perror("fork");
        exit(EXIT_FAILURE);
    }

    // קוד שרץ בתהליך הבן בלבד
    if (m_pid == 0) {

        // יצירת Session חדש וניתוק מה-Session הקודם
        if (setsid() == -1) {
            perror("setsid");
            _exit(EXIT_FAILURE);
        }

        // שינוי תיקיית העבודה לשורש מערכת הקבצים
        if (chdir("/") == -1) {
            perror("chdir");
            _exit(EXIT_FAILURE);
        }

        // קביעת מסכת הרשאות ברירת מחדל
        umask(027);


        // ==============================
        // ניתוק התקן הקלט מהטרמינל
        // ==============================

        // פתיחת /dev/null לקריאה ולכתיבה
        int devnull_fd = open("/dev/null", O_RDWR);

        if (devnull_fd == -1) {
            perror("open /dev/null");
            _exit(EXIT_FAILURE);
        }

        // הפניית STDIN אל /dev/null
        if (dup2(devnull_fd, STDIN_FILENO) == -1) {
            perror("dup2 stdin");
            _exit(EXIT_FAILURE);
        }

        // סגירת ה-FD המקורי
        if (close(devnull_fd) == -1) {
            perror("close devnull");
            _exit(EXIT_FAILURE);
        }


        // ==============================
        // הפניית פלט ושגיאות לקובץ לוג
        // ==============================

        // פתיחת קובץ הלוג
        int log_fd = open(
            "/tmp/kvd.log",
            O_WRONLY | O_CREAT | O_APPEND,
            0640
        );

        if (log_fd == -1) {
            perror("open log");
            _exit(EXIT_FAILURE);
        }

        // הפניית STDERR לקובץ הלוג
        if (dup2(log_fd, STDERR_FILENO) == -1) {
            perror("dup2 stderr");
            _exit(EXIT_FAILURE);
        }

        // הפניית STDOUT לקובץ הלוג
        if (dup2(log_fd, STDOUT_FILENO) == -1) {
            perror("dup2 stdout");
            _exit(EXIT_FAILURE);
        }

        // סגירת ה-FD המקורי
        if (close(log_fd) == -1) {
            perror("close log");
            _exit(EXIT_FAILURE);
        }


        // ==============================
        // יצירת PID File
        // ==============================

        // יצירת קובץ שמכיל את ה-PID של ה-Master
        // הפונקציה גם נועלת את הקובץ באמצעות flock
        int pidfile_fd = create_pidfile();

        if (pidfile_fd == -1) {
            _exit(EXIT_FAILURE);
        }

        // משתני המשאבים מאותחלים לערכים שמציינים כי עדיין אינם קיימים.
        // כך cleanup יכולה להיקרא בבטחה מכל נקודת כשל במהלך האתחול.
        int signal_fd = -1;
        int listening_fd = -1;
        int shm_fd = -1;
        void *shm_map = MAP_FAILED;
        int mutex_initialized = 0;
        int shm_created = 0;

        // מערכי ניהול ה-Workers מאותחלים לפני יצירת משאבים נוספים,
        // כדי שפונקציית cleanup תוכל לעבור עליהם בכל שלב.
        pid_t workers[MAX_WORKERS];
        int worker_ready[MAX_WORKERS] = {0};
        unsigned int restart_count[MAX_WORKERS] = {0};
        int worker_ipc_fds[MAX_WORKERS];
        int worker_disabled[MAX_WORKERS] = {0};
        int worker_connections[MAX_WORKERS] = {0};
        for (int i = 0; i < MAX_WORKERS; i++) {
            workers[i] = -1;
            worker_ipc_fds[i] = -1;
        }

        // ==============================
        // הכנת קבוצת ה-Signals של ה-Master
        // ==============================

        // יצירת קבוצת Signals ריקה
        sigset_t sig_set;

        if (sigemptyset(&sig_set) == -1) {
            perror("sigemptyset");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }

        // הוספת SIGTERM לקבוצה
        if (sigaddset(&sig_set, SIGTERM) == -1) {
            perror("sigaddset SIGTERM");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }

        // הוספת SIGCHLD לקבוצה
        if (sigaddset(&sig_set, SIGCHLD) == -1) {
            perror("sigaddset SIGCHLD");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }

        // חסימת שני ה-Signals בתהליך ה-Master
        // הם יתקבלו באמצעות signalfd ויטופלו בלולאת poll
        if (sigprocmask(SIG_BLOCK, &sig_set, NULL) == -1) {
            perror("sigprocmask");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }
        signal_fd = signalfd(-1, &sig_set, SFD_CLOEXEC | SFD_NONBLOCK);
        if (signal_fd == -1) {
            perror("signalfd");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);

        }
        /* ניקוי נתיב Socket שנשאר מהפעלה קודמת */
        if (unlink(KVD_SOCKET_PATH) == -1 && errno != ENOENT) {

            perror("unlink stale socket");

            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);

            _exit(EXIT_FAILURE);
        }
        shm_fd = create_shared_memory();
        if (shm_fd == -1) {
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }
        shm_created = 1;

        shm_map = map_shared_memory(shm_fd);
        if (shm_map == MAP_FAILED) {
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }
        if (initialize_shared_memory(shm_map) == -1) {
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }
        mutex_initialized = 1;

        shared_memory_header *header = (shared_memory_header *)shm_map;

        uint64_t hash_table_offset;

        kv_hash_table *hash_table = create_hash_table(
            shm_map,
            KVD_SHM_SIZE,
            &hash_table_offset
        );

        if (hash_table == NULL) {
            perror("create_hash_table");
            cleanup(pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds);
            _exit(EXIT_FAILURE);
        }

        header->hash_table_offset = hash_table_offset;

        // ==============================
        // יצירה ראשונית של ה-Workers
        // ==============================

        for (int i = 0; i < MAX_WORKERS; i++) {

            // יצירת Worker חדש ושמירת ה-PID שלו
            workers[i] = start_worker(
                i,
                pidfile_fd,
                shm_fd,
                hash_table_offset,
                worker_ipc_fds,
                &worker_ipc_fds[i],
                signal_fd,
                worker_path
            );

            // בדיקה האם יצירת התהליך נכשלה
            if (workers[i] == -1) {
                fprintf(
                    stderr,
                    "יצירת Worker %d נכשלה. מתחילים בכיבוי השרת.\n",
                    i
                );

                cleanup(
                    pidfile_fd,
                    signal_fd,
                    listening_fd,
                    shm_fd,
                    shm_map,
                    mutex_initialized,
                    shm_created,
                    workers,
                    worker_ipc_fds
                );
                _exit(EXIT_FAILURE);
            }
        }
        // ==============================
        // יצירת Socket ההאזנה של השרת
        // ==============================

        listening_fd = create_server_socket();
        if (listening_fd == -1) {
            perror("create_server_socket");
            cleanup(
                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                mutex_initialized, shm_created, workers, worker_ipc_fds
            );
            _exit(EXIT_FAILURE);
        }
        int fd_flags = fcntl(listening_fd, F_GETFD);

        if (fd_flags == -1) {
            perror("fcntl F_GETFD listening_fd");
            cleanup(
                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                mutex_initialized, shm_created, workers, worker_ipc_fds
            );
            _exit(EXIT_FAILURE);
        }

        if (fcntl(listening_fd, F_SETFD, fd_flags | FD_CLOEXEC) == -1) {
            perror("fcntl F_SETFD listening_fd");
            cleanup(
                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                mutex_initialized, shm_created, workers, worker_ipc_fds
            );
            _exit(EXIT_FAILURE);
        }
        if (start_server_listening(listening_fd) == -1) {
            perror("start_server_listening");
            cleanup(
                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                mutex_initialized, shm_created, workers, worker_ipc_fds
            );
            _exit(EXIT_FAILURE);
        }


        // ==============================
        // לולאת הניהול המרכזית של ה-Master
        // ==============================

        int shutdown_requested = 0;
        while (1) {
            struct pollfd poll_fds[2 + MAX_WORKERS];
            poll_fds[0].fd = signal_fd;
            poll_fds[0].events = POLLIN;
            poll_fds[0].revents = 0;
            poll_fds[1].fd = listening_fd;
            poll_fds[1].events = POLLIN;
            poll_fds[1].revents = 0;


            for (int i = 0; i < MAX_WORKERS; i++) {
                poll_fds[i + 2].fd = worker_ipc_fds[i];
                poll_fds[i + 2].events = POLLIN;
                poll_fds[i + 2].revents = 0;
            }
            int ret = poll(poll_fds, MAX_WORKERS + 2, -1);
            if (ret == -1) {
                if (errno == EINTR) {
                    continue;
                }
                perror("poll");
                cleanup(
                    pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                    mutex_initialized, shm_created, workers, worker_ipc_fds
                );
                _exit(EXIT_FAILURE);
            }
            if (ret > 0) {
                for (int i = 0; i < MAX_WORKERS; i++) {
                    int poll_index = i + 2;

                    if (worker_ipc_fds[i] < 0) {
                        continue;
                    }

                    if (poll_fds[poll_index].revents & POLLIN) {

                        worker_message message;
                        ssize_t bytes_received;

                        while (1) {
                            bytes_received = recv(
                                worker_ipc_fds[i],
                                &message,
                                sizeof(message),
                                MSG_TRUNC
                            );

                            if (bytes_received == -1 && errno == EINTR) {
                                continue;
                            }

                            break;
                        }

                        if (bytes_received == -1) {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                                continue;
                            }

                            perror("recv worker message");
                            close(worker_ipc_fds[i]);
                            worker_ipc_fds[i] = -1;
                            worker_ready[i] = 0;
                            continue;
                        }

                        if (bytes_received == 0) {
                            fprintf(stderr, "Worker #%d closed IPC connection\n", i);
                            close(worker_ipc_fds[i]);
                            worker_ipc_fds[i] = -1;
                            worker_ready[i] = 0;
                            continue;
                        }

                        if (bytes_received != sizeof(message)) {
                            fprintf(stderr, "Worker #%d sent invalid message size\n", i);
                            close(worker_ipc_fds[i]);
                            worker_ipc_fds[i] = -1;
                            worker_ready[i] = 0;
                            continue;
                        }
                        // בדיקת תקינות השדות המשותפים לכל הודעות ה-Worker
                        if (message.magic != WORKER_PROTOCOL_MAGIC ||
                            message.version != WORKER_PROTOCOL_VERSION ||
                            message.worker_id != (uint32_t)i ||
                            message.pid != (int32_t)workers[i]) {

                            fprintf(stderr,
                                    "Worker #%d sent invalid IPC message\n", i);

                            close(worker_ipc_fds[i]);
                            worker_ipc_fds[i] = -1;
                            worker_ready[i] = 0;
                            continue;
                        }

                        // טיפול לפי סוג ההודעה
                        if (message.type == WORKER_MSG_READY) {

                            if (worker_ready[i] == 0) {
                                worker_ready[i] = 1;

                                printf(
                                    "Worker #%d (PID %d) is READY\n",
                                    message.worker_id,
                                    message.pid
                                );
                            } else {
                                fprintf(
                                    stderr,
                                    "Protocol error: Worker #%d sent duplicate READY message\n",
                                    i
                                );
                                close(worker_ipc_fds[i]);
                                worker_ipc_fds[i] = -1;
                                worker_ready[i] = 0;
                                continue;
                            }

                        } else if (message.type == WORKER_MSG_CONNECTION_CLOSED) {

                            if (worker_ready[i] != 1) {
                                fprintf(
                                    stderr,
                                    "Protocol error: Worker #%d sent CONNECTION_CLOSED before READY\n",
                                    i
                                );

                                close(worker_ipc_fds[i]);
                                worker_ipc_fds[i] = -1;
                                worker_ready[i] = 0;
                                continue;
                            }

                            if (worker_connections[i] > 0) {
                                worker_connections[i]--;

                                printf(
                                    "Worker #%d connection closed. Active connections: %d\n",
                                    i,
                                    worker_connections[i]
                                );
                            } else {
                                fprintf(
                                    stderr,
                                    "Protocol error: Worker #%d reported a closed connection, but its counter is already zero\n",
                                    i
                                );
                                close(worker_ipc_fds[i]);
                                worker_ipc_fds[i] = -1;
                                worker_ready[i] = 0;
                                continue;
                            }

                        } else if (message.type == WORKER_MSG_SHM_MUTEX_FATAL) {
                            fprintf(
                                stderr,
                                "Worker #%d reported a fatal shared-memory mutex failure; shutting down.\n",
                                i
                            );
                            shutdown_requested = 1;
                            break;

                        } else {

                            fprintf(
                                stderr,
                                "Worker #%d sent unknown message type: %u\n",
                                i,
                                message.type
                            );

                            close(worker_ipc_fds[i]);
                            worker_ipc_fds[i] = -1;
                            worker_ready[i] = 0;
                            continue;
                        }
                    }
                    if (worker_ipc_fds[i] == -1) {
                        continue;
                    }
                    if (poll_fds[i + 2].revents & POLLNVAL) {
                        // ה-FD אינו תקף, ולכן אין לנסות לסגור אותו.
                        fprintf(stderr, "Worker %d IPC: POLLNVAL\n", i);
                        worker_ipc_fds[i] = -1;
                        worker_ready[i] = 0;
                    }
                    else if (poll_fds[i + 2].revents & POLLERR) {
                        fprintf(stderr, "Worker %d IPC: POLLERR\n", i);
                        close(worker_ipc_fds[i]);
                        worker_ipc_fds[i] = -1;
                        worker_ready[i] = 0;
                    }
                    else if (poll_fds[i + 2].revents & POLLHUP) {
                        fprintf(stderr, "Worker %d IPC: POLLHUP\n", i);
                        close(worker_ipc_fds[i]);
                        worker_ipc_fds[i] = -1;
                        worker_ready[i] = 0;
                    }
                }
                if (shutdown_requested) {
                    break;
                }
                if (poll_fds[0].revents & POLLIN) {
                    struct signalfd_siginfo signal_info;
                    ssize_t bytes_read;

                    while (1) {
                        bytes_read = read(signal_fd, &signal_info, sizeof(signal_info));

                        if (bytes_read == -1) {
                            if (errno == EINTR) {
                                continue;
                            }

                            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                                break;
                            }

                            perror("read signalfd");
                            cleanup(
                                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                                mutex_initialized, shm_created, workers, worker_ipc_fds
                            );
                            _exit(EXIT_FAILURE);
                        }

                        if (bytes_read == 0) {
                            fprintf(stderr, "read signalfd: unexpected EOF\n");
                            cleanup(
                                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                                mutex_initialized, shm_created, workers, worker_ipc_fds
                            );
                            _exit(EXIT_FAILURE);
                        }

                        if (bytes_read != sizeof(signal_info)) {
                            fprintf(stderr, "read signalfd: incomplete signal info\n");
                            cleanup(
                                pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                                mutex_initialized, shm_created, workers, worker_ipc_fds
                            );
                            _exit(EXIT_FAILURE);
                        }

                        // טיפול ב-Signal שהתקבל דרך signalfd.
                        if (signal_info.ssi_signo == SIGTERM) {
                            // יציאה מלולאת הניהול והעברת השליטה לשלב הכיבוי.
                            shutdown_requested = 1;
                            printf("Master received SIGTERM. Shutting down...\n");
                            break;
                        }
                        else if (signal_info.ssi_signo == SIGCHLD) {

                            // משתנה שיקבל את סטטוס הסיום של Worker
                            int status;

                            // איסוף כל הילדים שכבר הסתיימו
                            // SIGCHLD יכול להתמזג עם אירועי SIGCHLD נוספים
                            while (1) {

                                // בדיקת כל תהליכי הבן
                                // WNOHANG מונע חסימה
                                pid_t child_pid = waitpid(-1, &status, WNOHANG);


                                // נמצא ילד שהסתיים ונאסף
                                if (child_pid > 0) {

                                    // חיפוש המשבצת שבה שמור ה-PID
                                    int i;

                                    for (i = 0;
                                        i < MAX_WORKERS &&
                                        child_pid != workers[i];
                                        i++);

                                    // בדיקה האם ה-PID מוכר למערך
                                    if (i == MAX_WORKERS) {

                                        fprintf(
                                            stderr,
                                            "Unknown child PID: %d\n",
                                            child_pid
                                        );

                                        continue;
                                    }


                                    // הצגת הודעה על סיום ה-Worker
                                    printf(
                                        "Worker #%d (PID %d) terminated\n",
                                        i,
                                        child_pid
                                    );


                                    // ==============================
                                    // זיהוי סיבת סיום התהליך
                                    // ==============================

                                    // בדיקה האם התהליך הסתיים בצורה רגילה
                                    if (WIFEXITED(status)) {

                                        if (WEXITSTATUS(status) ==
                                            WORKER_EXIT_SHM_MUTEX_FATAL) {
                                            fprintf(
                                                stderr,
                                                "Worker #%d exited after a fatal shared-memory mutex failure; shutting down.\n",
                                                i
                                            );
                                            shutdown_requested = 1;
                                        }

                                        printf(
                                            "Worker #%d exited normally with code: %d\n",
                                            i,
                                            WEXITSTATUS(status)
                                        );
                                    }

                                    // בדיקה האם התהליך הסתיים בעקבות Signal
                                    else if (WIFSIGNALED(status)) {

                                        // קבלת מספר ה-Signal שגרם לסיום
                                        int sig = WTERMSIG(status);

                                        printf(
                                            "Worker #%d terminated by signal: %d (%s)\n",
                                            i,
                                            sig,
                                            strsignal(sig)
                                        );
                                    }


                                    // ==============================
                                    // עדכון מצב המשבצת
                                    // ==============================

                                    // התהליך הישן נאסף ולכן המשבצת פנויה
                                    workers[i] = -1;
                                    worker_ready[i] = 0;
                                    worker_connections[i] = 0;
                                    // ה-Worker הסתיים ונאסף: סוגרים את קצה ה-IPC של ה-Master
                                    if (worker_ipc_fds[i] >= 0) {
                                        if (close(worker_ipc_fds[i]) == -1) {
                                            perror("close worker IPC fd after exit");
                                        }
                                        worker_ipc_fds[i] = -1;
                                        worker_ready[i] = 0;
                                    }

                                    if (shutdown_requested) {
                                        continue;
                                    }

                                    // אם המשבצת הושבתה, לא מנסים להפעיל אותה מחדש
                                    if (worker_disabled[i]) {
                                        continue;
                                    }


                                    // ==============================
                                    // הגדלת מונה ניסיונות Restart
                                    // ==============================

                                    // מגדילים לפני ניסיון היצירה
                                    // כך המונה סופר ניסיונות ולא רק הצלחות
                                    restart_count[i]++;


                                    // ==============================
                                    // בדיקת מדיניות Restart
                                    // ==============================

                                    // בדיקה האם עדיין מותר לנסות להפעיל מחדש
                                    if (restart_count[i] <= MAX_RESTARTS) {

                                        printf(
                                            "Restarting Worker #%d "
                                            "(restart attempt: %u/%d)\n",
                                            i,
                                            restart_count[i],
                                            MAX_RESTARTS
                                        );
                                        worker_ready[i] = 0;
                                        worker_connections[i] = 0;
                                        // ניסיון ליצור Worker חלופי באותה משבצת
                                        workers[i] = start_worker(
                                            i,
                                            pidfile_fd,
                                            shm_fd,
                                            hash_table_offset,
                                            worker_ipc_fds,
                                            &worker_ipc_fds[i],
                                            signal_fd,
                                            worker_path
                                        );

                                        // בדיקה האם יצירת התהליך החלופי נכשלה
                                        if (workers[i] == -1) {

                                            // start_worker כבר מדווחת על שגיאת fork
                                            fprintf(
                                                stderr,
                                                "Worker #%d disabled: "
                                                "failed to create replacement.\n",
                                                i
                                            );

                                            // המשבצת אינה מכילה Worker פעיל
                                            workers[i] = -1;

                                            // השבתת המשבצת כדי שלא יבוצעו ניסיונות נוספים
                                            worker_disabled[i] = 1;
                                        }
                                    }

                                    // מכסת ניסיונות ה-Restart הסתיימה
                                    else {

                                        // השבתת המשבצת
                                        worker_disabled[i] = 1;

                                        printf(
                                            "Worker #%d disabled. "
                                            "Maximum restart attempts reached.\n",
                                            i
                                        );
                                    }

                                    // ממשיכים לבדוק האם יש ילדים נוספים לאיסוף
                                    continue;
                                }


                                // אין כרגע ילד נוסף שניתן לאסוף
                                if (child_pid == 0) {
                                    break;
                                }


                                // טיפול בשגיאות waitpid
                                if (child_pid == -1) {

                                    // הקריאה נקטעה על ידי Signal
                                    if (errno == EINTR) {
                                        continue;
                                    }

                                    // אין עוד תהליכי בן מתאימים
                                    if (errno == ECHILD) {
                                        break;
                                    }

                                    // שגיאה לא צפויה
                                    perror("waitpid");
                                    cleanup(
                                        pidfile_fd,
                                        signal_fd,
                                        listening_fd,
                                        shm_fd,
                                        shm_map,
                                        mutex_initialized,
                                        shm_created,
                                        workers,
                                        worker_ipc_fds
                                    );
                                    _exit(EXIT_FAILURE);
                                }
                            }

                        }
                    }
                }
                if (poll_fds[0].revents & POLLERR) {
                    fprintf(stderr, "poll: POLLERR on signalfd\n");
                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );
                    _exit(EXIT_FAILURE);
                }

                if (poll_fds[0].revents & POLLHUP) {
                    fprintf(stderr, "poll: POLLHUP on signalfd\n");
                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );
                    _exit(EXIT_FAILURE);
                }

                if (poll_fds[0].revents & POLLNVAL) {
                    fprintf(stderr, "poll: POLLNVAL on signalfd\n");
                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );
                    _exit(EXIT_FAILURE);
                }
                if (shutdown_requested) {
                    break;
                }
                if(poll_fds[1].revents & POLLIN){
                    int client_fd = accept_client(listening_fd);
                    if(client_fd < 0){
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            continue;
                        }

                        perror("accept_client");

                        cleanup(
                            pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                            mutex_initialized, shm_created, workers, worker_ipc_fds
                        );

                        _exit(EXIT_FAILURE);
                    }
                    struct ucred client_ucred;
                    socklen_t client_ucred_len = sizeof(client_ucred);
                    if(getsockopt(client_fd, SOL_SOCKET, SO_PEERCRED, &client_ucred, &client_ucred_len) == -1){
                        perror("getsockopt");
                        close(client_fd);
                        continue;
                    }
                    if(client_ucred_len != sizeof(client_ucred)){
                        fprintf(stderr, "Invalid SO_PEERCRED length\n");
                        close(client_fd);
                        continue;
                    }
                    int worker_index = select_worker(
                        workers,
                        worker_ipc_fds,
                        worker_ready,
                        worker_disabled,
                        worker_connections
                    );
                    
                    if (worker_index == -1)
                    {
                        fprintf(stderr, "No available workers to handle the client\n");

                        if (close(client_fd) == -1)
                        {
                            perror("close client_fd");
                        }

                        continue;
                    }
                    if (send_client_fd(
                            worker_ipc_fds[worker_index],
                            client_fd,
                            (uint32_t)worker_index,
                            client_ucred.pid) == -1)
                    {
                        close(client_fd);
                        close(worker_ipc_fds[worker_index]);
                        worker_ipc_fds[worker_index] = -1;
                        worker_ready[worker_index] = 0;
                        continue;
                    }

                    worker_connections[worker_index]++;
                    printf(
                        "Client PID %d assigned to Worker #%d. Active connections: %d\n",
                        client_ucred.pid,
                        worker_index,
                        worker_connections[worker_index]
                    );   
                    if(close(client_fd) == -1){
                        perror("close client_fd");
                    }

                }
                if(poll_fds[1].revents & POLLERR){
                    fprintf(stderr, "poll: POLLERR on listening socket\n");

                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );

                    _exit(EXIT_FAILURE);
                }
                if(poll_fds[1].revents & POLLHUP){
                    fprintf(stderr, "poll: POLLHUP on listening socket\n");

                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );

                    _exit(EXIT_FAILURE);
                }
                if(poll_fds[1].revents & POLLNVAL){
                    fprintf(stderr, "poll: POLLNVAL on listening socket\n");

                    cleanup(
                        pidfile_fd, signal_fd, listening_fd, shm_fd, shm_map,
                        mutex_initialized, shm_created, workers, worker_ipc_fds
                    );

                    _exit(EXIT_FAILURE);
                }
            }
        
        if (shutdown_requested)
            break;

        }


        // ==============================
        // שחרור מסודר של משאבי השרת
        // ==============================

        // cleanup מטפלת גם בסיום ה-Workers, באיסופם ובסגירת כל ה-FDs.
        cleanup(
            pidfile_fd,
            signal_fd,
            listening_fd,
            shm_fd,
            shm_map,
            mutex_initialized,
            shm_created,
            workers,
            worker_ipc_fds
        );

        printf("Master shutdown completed.\n");

        // סיום תקין של תהליך ה-Master
        exit(EXIT_SUCCESS);
    }


    // ==============================
    // התהליך המקורי
    // ==============================

    // התהליך המקורי מדווח את ה-PID של תהליך הדימון
    printf("child pid = %d\n", m_pid);

    return 0;
}


// ==================================================
// פונקציה ליצירת Worker חדש
// ==================================================

/* יוצרת ערוץ IPC ומפעילה Worker עם גישה למשאבי הזיכרון המשותף. */
static pid_t start_worker(
    int worker_index,
    int pidfile_fd,
    int shm_fd,
    uint64_t hash_table_offset,
    const int worker_ipc_fds[MAX_WORKERS],
    int *master_ipc_fd,
    int signal_fd,
    const char *worker_path
)
{
    // כברירת מחדל אין ל-Master ערוץ IPC תקין להחזיר
    *master_ipc_fd = -1;

    int ipc_pair[2];

    // יצירת שני קצוות מחוברים של ערוץ IPC ייעודי ל-Worker הזה
    if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, ipc_pair) == -1) {
        perror("socketpair");
        return -1;
    }
    // יצירת תהליך בן חדש
    pid_t pid = fork();

    // אם fork נכשל, מחזירים -1 ל-Master
    if (pid == -1) {

        int err = errno;

        close(ipc_pair[0]);
        close(ipc_pair[1]);

        errno = err;
        perror("fork worker");

        return -1;
    }


    // ==================================================
    // קוד שרץ רק בתהליך הבן – ה-Worker
    // ==================================================

    if (pid == 0) {

        // סגירת הקצה שמיועד ל-Master.
        // ה-Worker משתמש רק בקצה ipc_pair[1].
        if (close(ipc_pair[0]) == -1) {
            perror("worker: close master IPC endpoint");
            _exit(EXIT_FAILURE);
        }

        // סגירת signalfd של ה-Master.
        // ה-Worker לא אמור לקבל Signals דרך ה-signalfd של ה-Master.
        if (close(signal_fd) == -1) {
            perror("worker: close signal_fd");
            _exit(EXIT_FAILURE);
        }

        // סגירת קובץ ה-PID של ה-Master.
        // ה-Worker אינו אחראי לניהול קובץ ה-PID.
        if (close(pidfile_fd) == -1) {
            perror("worker: close pidfile_fd");
            _exit(EXIT_FAILURE);
        }

        // סגירת כל קצוות ה-IPC של ה-Master
        // השייכים ל-Workers האחרים.
        for (int i = 0; i < MAX_WORKERS; i++) {

            // מדלגים על המשבצת של ה-Worker הנוכחי.
            if (i == worker_index) {
                continue;
            }

            if (worker_ipc_fds[i] >= 0) {
                if (close(worker_ipc_fds[i]) == -1) {
                    perror("worker: close other worker IPC endpoint");
                    _exit(EXIT_FAILURE);
                }
            }
        }
        int shm_fd_flags = fcntl(shm_fd, F_GETFD);

        if (shm_fd_flags == -1) {
            perror("worker: fcntl F_GETFD shm_fd");
            _exit(EXIT_FAILURE);
        }

        if (fcntl(shm_fd, F_SETFD,
                shm_fd_flags & ~FD_CLOEXEC) == -1) {
            perror("worker: fcntl F_SETFD shm_fd");
            _exit(EXIT_FAILURE);
        }
        char worker_index_str[16];
        char ipc_fd_str[16];
        char shm_fd_str[16];
        char hash_table_offset_str[32];

        int n1 = snprintf(worker_index_str, sizeof(worker_index_str), "%d", worker_index);
        int n2 = snprintf(ipc_fd_str, sizeof(ipc_fd_str), "%d", ipc_pair[1]);
        int n3 = snprintf(shm_fd_str, sizeof(shm_fd_str), "%d", shm_fd);
        int n4 = snprintf(
            hash_table_offset_str,
            sizeof(hash_table_offset_str),
            "%llu",
            (unsigned long long)hash_table_offset
        );

        if (n1 < 0 || (size_t)n1 >= sizeof(worker_index_str) ||
            n2 < 0 || (size_t)n2 >= sizeof(ipc_fd_str) ||
            n3 < 0 || (size_t)n3 >= sizeof(shm_fd_str) ||
            n4 < 0 || (size_t)n4 >= sizeof(hash_table_offset_str)) {
            perror("snprintf worker arguments");
            _exit(EXIT_FAILURE);
        }

        char *const worker_argv[] = {
            "kvd-worker",
            worker_index_str,
            ipc_fd_str,
            shm_fd_str,
            hash_table_offset_str,
            NULL
        };

        execv(worker_path, worker_argv);

        perror("execv worker");
        _exit(EXIT_FAILURE);
        // בשלב הזה נשארים פתוחים:
        // ipc_pair[1] - ערוץ ה-IPC של ה-Worker.
        // shm_fd      - קובץ הזיכרון המשותף.
        //
        // בהמשך נבצע exec ונעביר את שני ה-FDs האלה
        // לתהליך worker החדש.
    }

    // קוד ה-Master:
    // סוגרים את הקצה שמיועד ל-Worker
    if (close(ipc_pair[1]) == -1) {
        // ה-Worker כבר נוצר, ולכן לא מחזירים -1 ומאבדים את ה-PID שלו
        perror("close worker IPC endpoint in master");
    }

    // שומרים את הקצה של ה-Master במשתנה שהועבר באמצעות מצביע
    *master_ipc_fd = ipc_pair[0];

    // ==================================================
    // קוד שרץ רק בתהליך האב – ה-Master
    // ==================================================

    // החזרת ה-PID של ה-Worker החדש ל-Master
    return pid;
}


// ==================================================
// שחרור משאבי השרת
// ==================================================

/* משחררת באופן מסודר את משאבי ה-Master ואת תהליכי ה-Worker. */
static void cleanup(
    int pidfile_fd,
    int signal_fd,
    int listening_fd,
    int shm_fd,
    void *shm_map,
    int mutex_initialized,
    int shm_created,
    pid_t workers[MAX_WORKERS],
    int worker_ipc_fds[MAX_WORKERS]
)
{
    // 1. בקשת סיום מכל Worker שעדיין רשום כפעיל.
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i] <= 0) {
            continue;
        }

        if (kill(workers[i], SIGTERM) == -1 && errno != ESRCH) {
            perror("kill worker during cleanup");
        }
    }

    // 2. המתנה ל-Workers ואיסוף תהליכי הבן.
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i] <= 0) {
            continue;
        }

        int status;
        pid_t result;

        do {
            result = waitpid(workers[i], &status, 0);
        } while (result == -1 && errno == EINTR);

        if (result == -1 && errno != ECHILD) {
            perror("waitpid during cleanup");
            // לא ניתן להוכיח שה-Worker הסתיים; יוצאים בלי לגעת בזיכרון המשותף.
            _exit(EXIT_FAILURE);
        }

        workers[i] = -1;
    }

    // 3. סגירת ערוצי ה-IPC של ה-Master.
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (worker_ipc_fds[i] < 0) {
            continue;
        }

        if (close(worker_ipc_fds[i]) == -1) {
            perror("close worker IPC fd during cleanup");
        }

        worker_ipc_fds[i] = -1;
    }

    // 4. הסרת קובץ ה-Socket וסגירת Socket ההאזנה, אם נוצר.
    // unlink מסיר את שם ה-Socket מה-Filesystem; close סוגר את ה-FD עצמו.
    if (listening_fd >= 0) {
        if (unlink(KVD_SOCKET_PATH) == -1 && errno != ENOENT) {
            perror("unlink listening socket path");
        }

        if (close(listening_fd) == -1) {
            perror("close listening socket");
        }
    }

    // 5. סגירת signalfd, אם נוצר.
    if (signal_fd >= 0 && close(signal_fd) == -1) {
        perror("close signalfd");
    }

    // 6. השמדת ה-Mutex רק אם אתחולו הושלם בהצלחה.
    if (mutex_initialized && shm_map != MAP_FAILED && shm_map != NULL) {
        shared_memory_header *header = (shared_memory_header *)shm_map;
        int mutex_result = pthread_mutex_destroy(&header->shm_mutex);

        if (mutex_result != 0) {
            errno = mutex_result;
            perror("pthread_mutex_destroy");
        }
    }

    // 7. ביטול המיפוי של הזיכרון המשותף.
    if (shm_map != MAP_FAILED && shm_map != NULL) {
        if (munmap(shm_map, KVD_SHM_SIZE) == -1) {
            perror("munmap shared memory");
        }
    }

    // 8. סגירת ה-FD של הזיכרון המשותף.
    if (shm_fd >= 0 && close(shm_fd) == -1) {
        perror("close shared memory fd");
    }

    // 9. הסרת אובייקט הזיכרון המשותף ממערכת הקבצים הווירטואלית.
    if (shm_created && shm_unlink("/kvd_shared_memory") == -1) {
        perror("shm_unlink");
    }

    // 10. סגירת PID File ושחרור נעילת flock.
    if (pidfile_fd >= 0 && close(pidfile_fd) == -1) {
        perror("close pidfile");
    }
}


/* בוחרת Worker זמין עם מספר החיבורים הפעילים הנמוך ביותר. */
int select_worker(
    const pid_t workers[],
    const int worker_ipc_fds[],
    const int worker_ready[],
    const int worker_disabled[],
    const int worker_connections[]
)
{
    int selected_worker = -1;
    int min_connections = INT_MAX;

    for (int i = 0; i < MAX_WORKERS; i++)
    {
        if (worker_ready[i] != 1)
            continue;

        if (worker_disabled[i] != 0)
            continue;

        if (workers[i] <= 0)
            continue;

        if (worker_ipc_fds[i] < 0)
            continue;

        if (worker_connections[i] < min_connections)
        {
            min_connections = worker_connections[i];
            selected_worker = i;
        }
    }

    return selected_worker;
}

/* מעבירה Worker הודעת IPC ואת מתאר חיבור הלקוח באמצעות SCM_RIGHTS. */
int send_client_fd(
    int worker_ipc_fd,
    int client_fd,
    uint32_t worker_id,
    pid_t client_pid
)
{
    worker_message msg = {
        .magic = WORKER_PROTOCOL_MAGIC,
        .version = WORKER_PROTOCOL_VERSION,
        .type = WORKER_MSG_NEW_CLIENT,
        .worker_id = worker_id,
        .pid = (int32_t)client_pid
    };

    struct iovec iov = {
        .iov_base = &msg,
        .iov_len = sizeof(msg)
    };

    union {
        struct cmsghdr alignment;
        char buffer[CMSG_SPACE(sizeof(int))];
    } control_buf;

    memset(&control_buf, 0, sizeof(control_buf));

    struct msghdr hdr = {0};

    hdr.msg_iov = &iov;
    hdr.msg_iovlen = 1;
    hdr.msg_control = control_buf.buffer;
    hdr.msg_controllen = sizeof(control_buf.buffer);

    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&hdr);
    if(cmsg == NULL){
        fprintf(stderr, "send_client_fd: CMSG_FIRSTHDR returned NULL\n");
        return -1;
    }
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(int));

    memcpy(CMSG_DATA(cmsg), &client_fd, sizeof(int));

    ssize_t sent;

    do {
        sent = sendmsg(worker_ipc_fd, &hdr, MSG_NOSIGNAL);
    } while (sent == -1 && errno == EINTR);

    if (sent == -1)
    {
        perror("sendmsg");
        return -1;
    }

    if ((size_t)sent != sizeof(msg))
    {
        fprintf(stderr, "sendmsg: incomplete message\n");
        return -1;
    }

    return 0;
}
