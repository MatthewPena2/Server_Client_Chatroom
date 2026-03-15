#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <string.h>
#include <unistd.h>
#include <netdb.h>

#define Host "127.0.0.1"

//--------------DECLARE GLOBAL VARAIBLES-------------//

int portNum = 5678;
pthread_mutex_t lock;
int sfd;

//------------DECLARE FUNCTIONS------------//

void* send_messages(void* arg); //sends the message to the server
void* recv_messages(void* arg); //receives the message from the server

//------------DEFINE FUNCTIONS------------//

//send_messages(): sends client messages to the server
void* send_messages(void* arg) {
  char message[922];
  while (1) {
    fgets(message, sizeof(message), stdin); //Gets the whole message line
    if (strncmp(message, "exit", 4) == 0) { //closes the socket when the client types "exit"
      printf("Leaving the chat...\n");
      shutdown(sfd, SHUT_RDWR); //shuts down socket send and receive operations
      close(sfd);
      exit(0);
    }
    pthread_mutex_lock(&lock); //Locks the send code so that one client sends at a time
    send(sfd, message, strlen(message), 0);
    pthread_mutex_unlock(&lock); //Unlocks the send code
  }
  return NULL;
}

//recv_messages(): receives messages sent by the server
void* recv_messages(void*arg) {
  char buffer[1024];
  int bytes_received;
  while ((bytes_received = recv(sfd, buffer, sizeof(buffer) - 1, 0)) > 0) { //while the client receives from the server, it will print on client terminal
    buffer[bytes_received] = '\0';
    printf("%s", buffer);

  }
  exit(0);
  return NULL;
}

//-----------MAIN FUNCTION-----------//
int main(int argc, char *argv[]) {

  //establishes connection on default portNum if no argument is given
  if(argc > 1){
    portNum = atoi(argv[1]);
    if(portNum <= 0 || portNum > 65535){
      fprintf(stderr, "Error: Port number should be a positive integer between 1 and 65535 \n");
      exit(1);
    }
  }

  if(portNum != 5678){
    printf("Attempting to connect on port number: %d \n", portNum);
  }else{
    printf("Attempting to connect on default port number: %d \n", portNum);
  }

  pthread_t send_thread, recv_thread;
  char username[100];
  sfd = socket(AF_INET, SOCK_STREAM, 0); //creates a socket file descriptor
  if (sfd < 0) {
    printf("Error: could not establish a socket for the client\n");
    return 1;
  }

  //Resolves the Host (127.0.0.1) into a hostent struct, hptr, to obtain information to create the server address
  struct hostent* hptr = gethostbyname(Host); 
  if (!hptr) {
    printf("Error: Host is invalid\n");
    return 1;
  }
  if (hptr->h_addrtype != AF_INET) {
    printf("Error: Invalid address family\n");
    return 1;
  }
	
  //Creates the server address
  struct sockaddr_in saddr;
  memset(&saddr, 0, sizeof(saddr));
  saddr.sin_family = AF_INET;
  saddr.sin_addr.s_addr = ((struct in_addr*) hptr->h_addr_list[0])->s_addr;
  saddr.sin_port = htons(portNum);

  //Connects to the server, sends error otherwise
  if (connect(sfd, (struct sockaddr*) &saddr, sizeof(saddr)) < 0) {
    printf("Error: Failed to connect to server\n");
    return 1;
  }

  pthread_mutex_init(&lock, NULL); //Initializes global lock
	
  printf("Enter your username: ");
  fgets(username, sizeof(username), stdin); //gets the username of the user
  username[strcspn(username, "\n")] = 0; //sets a null delimeter at the end of the username
  send(sfd, username, strlen(username), 0); //sends the username to the server

  pthread_create(&send_thread, NULL, send_messages, NULL); //creates a thread that runs the send_messages function
  pthread_create(&recv_thread, NULL, recv_messages, NULL); //creates a thread that runs the recv_messages function
	
  //joins the two threads when complete
  pthread_join(send_thread, NULL);
  pthread_join(recv_thread, NULL);
	
  pthread_mutex_destroy(&lock); //Destroys the lock
  close(sfd); //closes the socket
  return 0;
}
