import mpi.*;

public class laba2 {
    public static void main(String[] args) {
        MPI.Init(args);

        int rank = MPI.COMM_WORLD.Rank();
        int size = MPI.COMM_WORLD.Size();
        int TAG = 0;
        int[] buf = new int[1];


        buf[0] = rank;

        int[] received_message = new int[1];

        // 1. Блокирующий режим
        if (rank == 0) {
            MPI.COMM_WORLD.Sendrecv(buf, 0, 1, MPI.INT, rank + 1, TAG, received_message, 0, 1, MPI.INT, size - 1, TAG);
            buf[0] += received_message[0];
            System.out.println("Ранк:" + rank + " сумма: " + buf[0]);
        } else if (rank == (size - 1)){
            MPI.COMM_WORLD.Recv(received_message, 0, 1, MPI.INT, rank - 1, TAG);
            System.out.println("Ранк:" + rank + " сумма: " + received_message[0]);
            buf[0] += received_message[0];
            MPI.COMM_WORLD.Send(buf, 0, 1, MPI.INT, 0, TAG);
        } else {
            MPI.COMM_WORLD.Recv(received_message, 0, 1, MPI.INT, rank - 1, TAG);
            System.out.println("Ранк:" + rank + " сумма: " + received_message[0]);
            buf[0] += received_message[0];
            MPI.COMM_WORLD.Send(buf, 0, 1, MPI.INT, rank + 1, TAG);
        }

        buf[0] = rank;


        // 2. Неблокирующий режим
        if (rank == 0) {
            MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, rank + 1, TAG);
            Request req = MPI.COMM_WORLD.Irecv(received_message, 0, 1, MPI.INT, size - 1, TAG);



            req.Wait();
            buf[0] += received_message[0];
            System.out.println("Ранк:" + rank + " сумма: " + buf[0]);
        } else if (rank == (size - 1)) {
            Request req = MPI.COMM_WORLD.Irecv(received_message, 0, 1, MPI.INT, rank - 1, TAG);



            req.Wait();
            System.out.println("Ранк:" + rank + " сумма: " + received_message[0]);
            buf[0] += received_message[0];
            MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, 0, TAG);
        } else {
            Request req = MPI.COMM_WORLD.Irecv(received_message, 0, 1, MPI.INT, rank - 1, TAG);



            req.Wait();
            System.out.println("Ранк:" + rank + " сумма: " + received_message[0]);
            buf[0] += received_message[0];
            MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, rank + 1, TAG);
        }

        MPI.Finalize();
    }
}