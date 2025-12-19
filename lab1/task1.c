#include "mpi.h"
#include <stdio.h>

int main(int argc,char *argv[])
{
    int myrank, size, message;
    int TAG = 0;
    MPI_Status status;

    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &myrank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    message = myrank;

    if ((myrank % 2) == 0) {
        if ((myrank + 1) != size) {
            MPI_Send(&message, 1, MPI_INT, myrank + 1, TAG, MPI_COMM_WORLD);
            printf("Process %d sent %d to process %d\n", myrank, message, myrank + 1);
        }
    } else {
        MPI_Recv(&message, 1, MPI_INT, myrank - 1, TAG, MPI_COMM_WORLD, &status);
        printf("Process %d received %d from process %d\n", myrank, message, myrank - 1);
    }

    MPI_Finalize();
    return 0;
}
