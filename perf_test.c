#include "perf_common.h"
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <semaphore.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <signal.h>
#include <sys/wait.h>

/* 全局配置 */
static int g_data_size = 1024;
static int g_rounds = 1000;
static char *g_ipc_type = "unix";
static pid_t g_server_pid = 0;

/* 全局缓冲区（客户端使用） */
static char *g_send_buf = NULL;
static char *g_recv_buf = NULL;

/* 命名管道 FIFO */
static void fifo_server() {
    #define FIFO_IN  "/tmp/perf_fifo_in"
    #define FIFO_OUT "/tmp/perf_fifo_out"
    unlink(FIFO_IN); unlink(FIFO_OUT);
    mkfifo(FIFO_IN, 0666);
    mkfifo(FIFO_OUT, 0666);
    int fd_read = open(FIFO_IN, O_RDONLY);
    int fd_write = open(FIFO_OUT, O_WRONLY);
    if (fd_read == -1 || fd_write == -1) exit(1);
    char *buf = malloc(g_data_size);
    while (1) {
        ssize_t n = read(fd_read, buf, g_data_size);
        if (n <= 0) break;
        write(fd_write, buf, n);
    }
    free(buf);
    close(fd_read); close(fd_write);
    unlink(FIFO_IN); unlink(FIFO_OUT);
    exit(0);
}

static void fifo_client() {
    #define FIFO_IN  "/tmp/perf_fifo_in"
    #define FIFO_OUT "/tmp/perf_fifo_out"
    int fd_write = open(FIFO_IN, O_WRONLY);
    int fd_read  = open(FIFO_OUT, O_RDONLY);
    if (fd_write == -1 || fd_read == -1) exit(1);
    for (int i = 0; i < g_rounds; i++) {
        write(fd_write, g_send_buf, g_data_size);
        read(fd_read, g_recv_buf, g_data_size);
    }
    close(fd_write); close(fd_read);
}

/* 消息队列 */
static int msgid;
static void msg_cleanup(int sig) { msgctl(msgid, IPC_RMID, NULL); exit(0); }

static void msg_server() {
    msgid = msgget(12345, IPC_CREAT | 0666);
    if (msgid == -1) exit(1);
    signal(SIGINT, msg_cleanup);
    signal(SIGTERM, msg_cleanup);
    struct msgbuf { long mtype; char data[1]; };
    struct msgbuf *msg = malloc(sizeof(long) + g_data_size);
    while (1) {
        if (msgrcv(msgid, msg, g_data_size, 1, 0) <= 0) break;
        msg->mtype = 2;
        msgsnd(msgid, msg, g_data_size, 0);
    }
    free(msg);
    msgctl(msgid, IPC_RMID, NULL);
    exit(0);
}

static void msg_client() {
    msgid = msgget(12345, 0666);
    if (msgid == -1) exit(1);
    struct msgbuf { long mtype; char data[1]; };
    struct msgbuf *msg = malloc(sizeof(long) + g_data_size);
    msg->mtype = 1;
    for (int i = 0; i < g_rounds; i++) {
        memcpy(msg->data, g_send_buf, g_data_size);
        msgsnd(msgid, msg, g_data_size, 0);
        msgrcv(msgid, msg, g_data_size, 2, 0);
        memcpy(g_recv_buf, msg->data, g_data_size);
    }
    free(msg);
}

/* 共享内存 + 信号量 */
static int shmid;
static sem_t *sem_data, *sem_resp;

static void shm_server() {
    shmid = shmget(6789, g_data_size, IPC_CREAT | 0666);
    if (shmid == -1) exit(1);
    char *shm_ptr = shmat(shmid, NULL, 0);
    if (shm_ptr == (void*)-1) exit(1);
    sem_unlink("/sem_data"); sem_unlink("/sem_resp");
    sem_data = sem_open("/sem_data", O_CREAT, 0666, 0);
    sem_resp = sem_open("/sem_resp", O_CREAT, 0666, 0);
    if (sem_data == SEM_FAILED || sem_resp == SEM_FAILED) exit(1);
    char *buf = malloc(g_data_size);
    while (1) {
        sem_wait(sem_data);
        memcpy(buf, shm_ptr, g_data_size);
        sem_post(sem_resp);
    }
    free(buf);
    shmdt(shm_ptr);
    exit(0);
}

static void shm_client() {
    shmid = shmget(6789, g_data_size, 0666);
    if (shmid == -1) exit(1);
    char *shm_ptr = shmat(shmid, NULL, 0);
    if (shm_ptr == (void*)-1) exit(1);
    sem_data = sem_open("/sem_data", 0);
    sem_resp = sem_open("/sem_resp", 0);
    if (sem_data == SEM_FAILED || sem_resp == SEM_FAILED) exit(1);
    for (int i = 0; i < g_rounds; i++) {
        memcpy(shm_ptr, g_send_buf, g_data_size);
        sem_post(sem_data);
        sem_wait(sem_resp);
    }
    shmdt(shm_ptr);
    shmctl(shmid, IPC_RMID, NULL);
    sem_close(sem_data); sem_close(sem_resp);
    sem_unlink("/sem_data"); sem_unlink("/sem_resp");
}

/* Unix域套接字 */
static void unix_server() {
    int listen_fd, conn_fd;
    struct sockaddr_un addr;
    unlink("/tmp/perf_unix.sock");
    listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    CHECK(listen_fd, "socket");
    addr.sun_family = AF_UNIX;
    strcpy(addr.sun_path, "/tmp/perf_unix.sock");
    CHECK(bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr)), "bind");
    CHECK(listen(listen_fd, 5), "listen");
    conn_fd = accept(listen_fd, NULL, NULL);
    CHECK(conn_fd, "accept");
    char *buf = malloc(g_data_size);
    while (1) {
        ssize_t n = read(conn_fd, buf, g_data_size);
        if (n <= 0) break;
        write(conn_fd, buf, n);
    }
    free(buf);
    close(conn_fd); close(listen_fd);
    unlink("/tmp/perf_unix.sock");
    exit(0);
}

static void unix_client() {
    int sock_fd;
    struct sockaddr_un addr;
    sock_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    CHECK(sock_fd, "socket");
    addr.sun_family = AF_UNIX;
    strcpy(addr.sun_path, "/tmp/perf_unix.sock");
    CHECK(connect(sock_fd, (struct sockaddr*)&addr, sizeof(addr)), "connect");
    for (int i = 0; i < g_rounds; i++) {
        write(sock_fd, g_send_buf, g_data_size);
        read(sock_fd, g_recv_buf, g_data_size);
    }
    close(sock_fd);
}

/* 测试驱动 */
static void run_test(double *avg_latency, double *throughput_mbps) {
    g_send_buf = malloc(g_data_size);
    g_recv_buf = malloc(g_data_size);
    memset(g_send_buf, 'A', g_data_size);
    memset(g_recv_buf, 0, g_data_size);

    pid_t pid = fork();
    if (pid == 0) {
        if (strcmp(g_ipc_type, "fifo") == 0) fifo_server();
        else if (strcmp(g_ipc_type, "msg") == 0) msg_server();
        else if (strcmp(g_ipc_type, "shm") == 0) shm_server();
        else if (strcmp(g_ipc_type, "unix") == 0) unix_server();
        else exit(1);
    } else {
        g_server_pid = pid;
        usleep(200000);
        double start = get_time_us();
        if (strcmp(g_ipc_type, "fifo") == 0) fifo_client();
        else if (strcmp(g_ipc_type, "msg") == 0) msg_client();
        else if (strcmp(g_ipc_type, "shm") == 0) shm_client();
        else if (strcmp(g_ipc_type, "unix") == 0) unix_client();
        else exit(1);
        double end = get_time_us();
        double total_us = end - start;
        *avg_latency = total_us / g_rounds;
        double total_bytes = (double)g_data_size * g_rounds * 2;
        double total_sec = total_us / 1e6;
        *throughput_mbps = (total_bytes / total_sec) / (1024 * 1024);
        kill(g_server_pid, SIGTERM);
        wait(NULL);
    }
    free(g_send_buf);
    free(g_recv_buf);
}

int main(int argc, char *argv[]) {
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--type") == 0 && i+1 < argc) g_ipc_type = argv[++i];
        else if (strcmp(argv[i], "--size") == 0 && i+1 < argc) g_data_size = atoi(argv[++i]);
        else if (strcmp(argv[i], "--rounds") == 0 && i+1 < argc) g_rounds = atoi(argv[++i]);
        else if (strcmp(argv[i], "--help") == 0) {
            printf("Usage: %s --type [fifo|msg|shm|unix] --size <bytes> --rounds <count>\n", argv[0]);
            return 0;
        }
    }
    if (g_data_size <= 0 || g_rounds <= 0) {
        fprintf(stderr, "Invalid size or rounds\n");
        return 1;
    }
    double avg_lat = 0, tp = 0;
    run_test(&avg_lat, &tp);
    printf("IPC: %s, Size: %d bytes, Rounds: %d\n", g_ipc_type, g_data_size, g_rounds);
    printf("Average Latency: %.2f us\n", avg_lat);
    printf("Throughput: %.2f MB/s\n", tp);
    return 0;
}
