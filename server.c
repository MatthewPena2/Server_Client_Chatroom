#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <sys/time.h>

//Host IP: "127.0.0.1"
#define maxConnects 8

//--------------DECLARE GLOBAL VARIABLES---------------//

int portNum = 5678;
pthread_mutex_t file_lock, send_lock, thread_lock, socket_lock; //declare mutex locks
int client_socks[maxConnects] = {0}; //used to track the client socket file descriptors of clients connected
pthread_t clientThreads[maxConnects] = {0}; //tracks client pthreads
volatile sig_atomic_t keepServer = 1; //variable used with signal handling; while 1, server is kept running

//------------------CREATE STRUCT------------------//

//client struct - contains client file descriptor, client address, pthread array position, and username
struct acceptedClient{
  char username[100]; //char array for username
  int CSFD; //client socket file descriptor
  int pthread_slot; //slot num used to attach a client pthread to the array of client pthreads
  struct sockaddr_in address; //client address
};

//------------------DECLARE FUNCTIONS------------------//

struct sockaddr_in createAddress(int port); //creates a socket address

int listenForConnections(int sfd); //utilizes listen() to listen for incoming connections

struct acceptedClient* acceptConnections(int sfd); //accepts incoming connections; returns a populated client struct

void startAcceptConnections(int sfd); //creates a separate thread to accept clients

void* clientAcceptor(void* arg); //calls acceptConnections to accept queued clients (from listen())

void clientHandler(struct acceptedClient* client, int pthreadNum); //creates a separate thread to read, write, and append from/to client

void* RWAClient(void* arg); //receives a message from the client, writes message to other clients, and writes messages to chat_log

void appendToFile(char* message); //takes in a message and appends it to the file chat_logs

void sendToClients(char* message, int cfd); //takes in a message and the client socket file descriptor to send a message to all clients except the client who sent the message

void signalHandler(int sig); //handles incoming signals from the terminal

void cleanupHandler(void* arg); //handles cleanup after a thread has finished executing (client disconnects)
//------------------DEFINE FUNCTIONS------------------//

//createAddress() - used to create a server address that accepts any address on portNum
struct sockaddr_in createAddress(int port){
  struct sockaddr_in socketAddress;
  socketAddress.sin_family = AF_INET;
  socketAddress.sin_port = htons(port);
  socketAddress.sin_addr.s_addr = INADDR_ANY;
  
  return socketAddress;
}

//listenForConnections() - listens for up to maxConnects connections; returns result for error handling
int listenForConnections(int sfd){
  int result = listen(sfd, maxConnects);

  return result;
}

//acceptConnections() - accepts incoming connctions; returns populated client struct
struct acceptedClient* acceptConnections(int sfd){
  struct sockaddr_in clientAddress; //creates client address variable
  socklen_t clientAddressSize = sizeof(clientAddress); //accept() requires a pointer to the size of the address of socklen_t
  int cfd = accept(sfd, (struct sockaddr*) &clientAddress, &clientAddressSize); //client socket file descriptor will be (-) if error

  if(cfd<0){ //if the file descriptor is negative, error has occurred; return NULL;
    return NULL;
  }

  //create and populate a client pointer of type acceptedClient; return this new client
  struct acceptedClient* client = malloc(sizeof(struct acceptedClient));
  client->CSFD = cfd;
  client->address = clientAddress; 

  pthread_mutex_lock(&socket_lock); //add the new cfd to the array of cfd; use mutex to ensure safety
  for (int i = 0; i < maxConnects; i++) {
    if (client_socks[i] == 0) {
      client_socks[i] = cfd;
      client->pthread_slot = i;
      break;
    }
  }
  pthread_mutex_unlock(&socket_lock);
  printf("Client Accepted!\n");

  return client;
}

//startAcceptConnections() - spawns a separate thread to accept clients
void startAcceptConnections(int sfd){

  pthread_t acceptorThread; 

  int* arg = malloc(sizeof(int)); //clientAcceptor is of type void*; an int* must be used to pass SSFD
  *arg = sfd;

  if(pthread_create(&acceptorThread, NULL, clientAcceptor, arg) != 0){
    perror("pthread_create\n"); //if thread creation fails, free memory and return
    free(arg);
    return;
  }

  pthread_detach(acceptorThread); //once complete, detach thread

}

//clientAcceptor() - executes on a separate thread; calls accept connections to accept new clients
void* clientAcceptor(void* arg){
  
  errno = 0; //reset errno
  
  int sfd = *(int*)arg; //takes in void* argument; casts to int* and passes to SSFD variable
  free(arg); //free allocated memory (from startAcceptConnections())

  while(keepServer){ //stores new client; passes the client to the client handler

    struct acceptedClient* newClient = acceptConnections(sfd);

    if(newClient == NULL){ //if error with creating client
      if(!keepServer){ //check if server has been signaled for shutdown
        break;
      }else if(errno != 0){ //if server is still running, error is with accept()
        perror("accept");
      }
      continue;
    }

    int pthreadNum = newClient->pthread_slot;
    clientHandler(newClient, pthreadNum);
  
  }

  return NULL; //return NULL; required by void* function
}

//clientHandler() - spawns a new thread to read, write, and append to chat_log from client
void clientHandler(struct acceptedClient* client, int pthreadNum){

  pthread_mutex_lock(&thread_lock);
  pthread_create(&clientThreads[pthreadNum], NULL, RWAClient, (void *)client);
  pthread_detach(clientThreads[pthreadNum]);
  pthread_mutex_unlock(&thread_lock);
  
}

//RWAClient() - read incoming data from client while also sending to clients and appending to file
void* RWAClient(void* arg){
  struct acceptedClient *client = (struct acceptedClient *)arg;//casts the argument to a struct pinter and assigns it to a new struct pointer, client.
  int cfd = client->CSFD; //sets the client's CSFD equal to an int variable cfd.

  pthread_cleanup_push(cleanupHandler, client); //register cleanup handler

  char buffer[922];
  char full_message[1024];
  char disconnect_message[150];
  full_message[0] = '\0'; //Initializes the full_message char array with a null delimeter.

  int initial_amount = recv(cfd, buffer, sizeof(buffer) - 1, 0); //receives the first message from the client and stores it in a char buffer
  buffer[initial_amount] = '\0'; //adds null delimeter to the end of the buffer
  strncpy(client->username, buffer, sizeof(client->username) - 1);//copies the buffer into the client usernmae
  client->username[sizeof(client->username) - 1] = '\0';//adds a null delimeter to the end of the client username

  snprintf(full_message, sizeof(full_message), "%s Has Connected.\n", client->username);//copies a formatted connected message into full_message
  printf("%s", full_message);

  sendToClients(full_message, cfd);//sends the value of full_message and the cfd into the sendToClients function
  appendToFile(full_message);//sends the value of full_message into the appendToFile function

  struct timeval timeout; //use timeval struct to set a one second buffer that will manage recv()
  timeout.tv_sec = 1;
  timeout.tv_usec = 0;
  setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, (const char*)&timeout, sizeof(timeout));

  while(1){

    //receive message from client and store in buffer; size of message in amountReceived
    int amountReceived = recv(cfd, buffer, sizeof(buffer) - 1, 0);

    if (amountReceived > 0){ //if a message is sent

      buffer[amountReceived] = '\0'; //set a null delimiter at the end of the message
      full_message[0] = '\0';//clears the char array and sets a null deliemter at the start
      snprintf(full_message, sizeof(full_message), "%s: %s", client->username, buffer); //copies a formatted message from the client into full_message
      printf("%s", full_message); //print message to terminal (on server side)

      sendToClients(full_message, cfd); //send the message to other connected clients
      appendToFile(full_message); //append message to chat_log
    }
    else if (amountReceived == 0){ //recv() will return 0 if connection was closed by the client
      break;
    }
    else {
      if(!keepServer && (errno == EAGAIN || errno == EWOULDBLOCK)){ //if recv blocks and server shutdown has been initiated, break from loop
        break;
      } 
      else if(errno == EAGAIN || errno == EWOULDBLOCK){ //no server shutdown, so continue
        continue;
      }
      else{ //recv() returns -1 when an error occurs
	perror("recv()\n");
	break;
      }
    }
  }

  snprintf(disconnect_message, sizeof(disconnect_message), "%s Has Disconnected.\n", client->username); //copies a formatted disconnect message full_message
  printf("%s", disconnect_message);
  sendToClients(disconnect_message, cfd); //notify connected clients when another client disconnects
  appendToFile(disconnect_message); //append disconnection notice to chat_log

  pthread_cleanup_pop(1); //execute cleanup
  printf("Cleanup Complete!\n");

  return NULL;  //return NULL; required by void* function
}

//appendToFile() - appends the message(s) received by the server to a chat_log file; server automatically creates a new log for each session in main()
void appendToFile(char* message) {
  pthread_mutex_lock(&file_lock);//locks the code that accesses & appends to the chat_logs file
	
  FILE* fp = fopen("chat_logs", "a"); //declare a file pointer and open a appendable file called chat_logs
  if (fp != NULL) { //makes sure that fopen was successful
    fprintf(fp, "%s", message); //appends the message into the file
  }
  else {
    perror("fopen");
    pthread_mutex_unlock(&file_lock); //premature unlock if fopen fails, return early
    return;
  }
	
  pthread_mutex_unlock(&file_lock);//unlocks the code
  fclose(fp);
}

//sendToClients() - writes message received by the server to every client but the client who sent the message
void sendToClients(char* message, int cfd) {

  pthread_mutex_lock(&send_lock); //send message lock
  pthread_mutex_lock(&socket_lock); //socket lock
  for (int i = 0; i < maxConnects; i++) { //sends message to all clients besides the one who sent the message by looping across client_socks
    if ((client_socks[i] != cfd) && (client_socks[i] != 0)) {
      send(client_socks[i], message, strlen(message), 0);
    }
  }
  pthread_mutex_unlock(&socket_lock);
  pthread_mutex_unlock(&send_lock); 
}

//signalHandler() - instead of killing the process w/o cleanup, signal handler will terminate a while loop that keeps the server running
//and allow for cleanup code execution (at the bottom of main function)
void signalHandler(int sig){
  keepServer = 0;
}

//cleanupHandler() - handles cleanup after a thread is done executing
void cleanupHandler(void* arg){
  struct acceptedClient* client = (struct acceptedClient*)arg; //cast void arg into struct acceptedClient; pass into client

  if(client){
    
    pthread_mutex_lock(&socket_lock);
    client_socks[client->pthread_slot] = 0; //zero out the disconnected client in cfd array (free slot)
    pthread_mutex_unlock(&socket_lock);

    pthread_mutex_lock(&thread_lock);
    clientThreads[client->pthread_slot] = 0; //zero out the clientThread array slot (free slot)
    pthread_mutex_unlock(&thread_lock);

    close(client->CSFD); //close cfd
    free(client); //free allocated memory
  }
}

//-----------------MAIN FUNCTION------------------//

int main(int argc, char *argv[]){

  //get custom port number, if no arg, use default
  if(argc > 1) {
    portNum = atoi(argv[1]);
    if(portNum <= 0 || portNum > 65535){
      fprintf(stderr, "Error: Port number should be a positive integer between 1 and 65535\n");
      exit(1);
    }
  }

  if(portNum != 5678){
    printf("Establishing server on port number: %d \n", portNum);
  }else{
    printf("Establishing server on the default port number: %d \n", portNum);
  }

  //initialize errno for errors
  errno = 0;

  //create server socket; save in SSFD (Server Socket File Descriptor)
  int SSFD = socket(AF_INET, SOCK_STREAM, 0);

  //error handling: exit if error occurrred with creating server socket
  if(SSFD < 0){
    perror("socket\n");
    exit(1);
  }

  //create server address using createAddress()
  struct sockaddr_in serverAddress = createAddress(portNum);

  //bind the server socket to the socket address
  int bindResult = bind(SSFD, (struct sockaddr*)&serverAddress, sizeof(serverAddress));
   
  //error handling: if bind fails, print error
  //if error, shutdown and free memory
  if(bindResult < 0){
    if(errno != 0){
      printf("Error: %s \n", strerror(errno));
    }
    perror("bind\n");
    shutdown(SSFD, SHUT_RDWR);
    close(SSFD);

    exit(1);
  }

  if(bindResult == 0){ //if success, print success message
    printf("The bind was a success!\n");
  }

  //open new chat_log and mutex locks
  fclose(fopen("chat_logs", "w"));
  pthread_mutex_init(&file_lock, NULL);
  pthread_mutex_init(&send_lock, NULL);
  pthread_mutex_init(&thread_lock, NULL);
  pthread_mutex_init(&socket_lock, NULL);

  //listen for incoming connections
  printf("To safely terminate the server, press CTRL+C\n");
  printf("Listening for connections...\n");
  int listenResult = listenForConnections(SSFD);
  
  //error handling - if listen function failed, free memory and shutdown SSFD; exit program
  if(listenResult < 0){
    perror("listen\n");
    shutdown(SSFD, SHUT_RDWR);
    close(SSFD);

    exit(1);
  }

  //signal handling - keep server alive until "CTRL+C" has been received;
  //exit loop and execute cleanup
  struct sigaction sa;
  sa.sa_handler = signalHandler;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  sigaction(SIGINT, &sa, NULL);

  //spawn thread to accept incoming connections; pass server socket file descriptor
  startAcceptConnections(SSFD);

  //keep server running
  while(keepServer){
    sleep(1);
  }

  //----------INTIIATE GRACEFUL SHUTDOWN----------//

  //Disconnect any active clients, join any operating threads, close connections, sockets, fp*s and destroy locks

  printf("\nDisconnecting any connected clients...\n");
  sleep(1); //add delay to allow threads to finish

  //safeguard: close any remaining client sockets
  pthread_mutex_lock(&socket_lock);
  for(int j = 0; j < maxConnects; j++){
    if(client_socks[j] != 0){
      shutdown(client_socks[j], SHUT_RDWR);
      close(client_socks[j]);
      client_socks[j] = 0;
    }
  }
  pthread_mutex_unlock(&socket_lock);

  //close connection, shutdown SSFD, destroy locks
  printf("Shutting down gracefully...\n");

  //fclose(fpOpen);
  shutdown(SSFD, SHUT_RDWR);
  close(SSFD);

  pthread_mutex_destroy(&file_lock);
  pthread_mutex_destroy(&send_lock);
  pthread_mutex_destroy(&thread_lock);
  pthread_mutex_destroy(&socket_lock);

  printf("Shutdown Sucessful!\n");
  return 0;
}
