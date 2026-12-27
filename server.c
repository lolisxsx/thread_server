#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define DEFAULT_PORT 8080
#define BACKLOG 16
#define BUFFER_SIZE 1024

typedef struct {
    int fd;
    struct sockaddr_in address;
} client_info;

static pthread_mutex_t stats_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t clients_finished = PTHREAD_COND_INITIALIZER;
static int active_connections = 0;
static volatile sig_atomic_t stop_requested = 0;
static int listening_socket = -1;

static void handle_sigint(int signal_number)
{
    (void)signal_number;
    stop_requested = 1;

    /* close() is async-signal-safe and makes the blocking accept() return. */
    if (listening_socket != -1) {
        close(listening_socket);
        listening_socket = -1;
    }
}

static int send_all(int fd, const char *data, size_t length)
{
    size_t sent = 0;

    while (sent < length) {
        ssize_t result = send(fd, data + sent, length - sent, 0);
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (result == 0) {
            return -1;
        }
        sent += (size_t)result;
    }
    return 0;
}

static void *client_worker(void *argument)
{
    client_info *client = argument;
    int client_fd = client->fd;
    char address_text[INET_ADDRSTRLEN] = "unknown";
    inet_ntop(AF_INET, &client->address.sin_addr,
              address_text, sizeof(address_text));
    unsigned short client_port = ntohs(client->address.sin_port);
    free(client);

    pthread_mutex_lock(&stats_mutex);
    active_connections++;
    int current_count = active_connections;
    pthread_mutex_unlock(&stats_mutex);

    printf("Client connected: %s:%hu | active=%d\n",
           address_text, client_port, current_count);
    fflush(stdout);

    const char welcome[] = "Connected to the threaded server. Send a line; it will be echoed.\n";
    if (send_all(client_fd, welcome, sizeof(welcome) - 1) == 0) {
        char buffer[BUFFER_SIZE];

        for (;;) {
            ssize_t received = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
            if (received == 0) {
                break;
            }
            if (received < 0) {
                if (errno == EINTR) {
                    continue;
                }
                perror("recv");
                break;
            }

            buffer[received] = '\0';
            printf("Received from %s:%hu: %s",
                   address_text, client_port, buffer);
            fflush(stdout);

            const char prefix[] = "Echo: ";
            if (send_all(client_fd, prefix, sizeof(prefix) - 1) < 0 ||
                send_all(client_fd, buffer, (size_t)received) < 0) {
                break;
            }
        }
    }

    close(client_fd);

    pthread_mutex_lock(&stats_mutex);
    active_connections--;
    current_count = active_connections;
    if (active_connections == 0) {
        pthread_cond_signal(&clients_finished);
    }
    pthread_mutex_unlock(&stats_mutex);

    printf("Client disconnected: %s:%hu | active=%d\n",
           address_text, client_port, current_count);
    fflush(stdout);

    return NULL;
}

int main(int argc, char **argv)
{
    int port = DEFAULT_PORT;

    if (argc > 2) {
        fprintf(stderr, "Usage: %s [port]\n", argv[0]);
        return EXIT_FAILURE;
    }
    if (argc == 2) {
        char *end = NULL;
        long parsed = strtol(argv[1], &end, 10);
        if (*argv[1] == '\0' || *end != '\0' || parsed < 1 || parsed > 65535) {
            fprintf(stderr, "Invalid port. Use a value from 1 to 65535.\n");
            return EXIT_FAILURE;
        }
        port = (int)parsed;
    }

    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = handle_sigint;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGINT, &action, NULL) == -1) {
        perror("sigaction");
        return EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);

    listening_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (listening_socket == -1) {
        perror("socket");
        return EXIT_FAILURE;
    }

    int reuse = 1;
    if (setsockopt(listening_socket, SOL_SOCKET, SO_REUSEADDR,
                   &reuse, sizeof(reuse)) == -1) {
        perror("setsockopt");
        close(listening_socket);
        return EXIT_FAILURE;
    }

    struct sockaddr_in server_address;
    memset(&server_address, 0, sizeof(server_address));
    server_address.sin_family = AF_INET;
    server_address.sin_addr.s_addr = htonl(INADDR_ANY);
    server_address.sin_port = htons((unsigned short)port);

    if (bind(listening_socket, (struct sockaddr *)&server_address,
             sizeof(server_address)) == -1) {
        perror("bind");
        close(listening_socket);
        return EXIT_FAILURE;
    }

    if (listen(listening_socket, BACKLOG) == -1) {
        perror("listen");
        close(listening_socket);
        return EXIT_FAILURE;
    }

    printf("Server is listening on port %d. Press Ctrl+C to stop.\n", port);
    fflush(stdout);

    while (!stop_requested) {
        struct sockaddr_in peer_address;
        socklen_t peer_length = sizeof(peer_address);

        int client_fd = accept(listening_socket,
                               (struct sockaddr *)&peer_address,
                               &peer_length);
        if (client_fd == -1) {
            if (errno == EINTR) {
                continue;
            }
            if (stop_requested || errno == EBADF || errno == EINVAL) {
                break;
            }
            perror("accept");
            continue;
        }

        client_info *client = malloc(sizeof(*client));
        if (client == NULL) {
            perror("malloc");
            close(client_fd);
            continue;
        }
        client->fd = client_fd;
        client->address = peer_address;

        pthread_t thread_id;
        int result = pthread_create(&thread_id, NULL, client_worker, client);
        if (result != 0) {
            fprintf(stderr, "pthread_create: %s\n", strerror(result));
            close(client_fd);
            free(client);
            continue;
        }

        result = pthread_detach(thread_id);
        if (result != 0) {
            fprintf(stderr, "pthread_detach: %s\n", strerror(result));
            /* The worker is already running; do not free its argument here. */
        }
    }

    if (listening_socket != -1) {
        close(listening_socket);
        listening_socket = -1;
    }

    printf("Stopping server: waiting for active clients...\n");
    fflush(stdout);

    pthread_mutex_lock(&stats_mutex);
    while (active_connections > 0) {
        pthread_cond_wait(&clients_finished, &stats_mutex);
    }
    pthread_mutex_unlock(&stats_mutex);

    pthread_cond_destroy(&clients_finished);
    pthread_mutex_destroy(&stats_mutex);

    printf("Server stopped. All client connections are closed.\n");
    return EXIT_SUCCESS;
}
