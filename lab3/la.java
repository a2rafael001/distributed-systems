package mpi;

import mpi.*;
import java.util.Arrays;
import java.util.Random;

class Main {
    public static void main(String[] args) throws MPIException {
        MPI.Init(args);
        int rank = MPI.COMM_WORLD.Rank();
        int size = MPI.COMM_WORLD.Size();

        long startTime = System.currentTimeMillis();

        Random rand = new Random();
        int start = 3;
        int end = size - 1;
        int mid = (start + end) / 2;

        if (rank >= start) {
            int value = rand.nextInt(100);

            if (rank <= mid) {
                // первая половина в процесс 1
                MPI.COMM_WORLD.Isend(new int[]{value}, 0, 1, MPI.INT, 1, 0);
            } else {
                // вторая половина в процесс 2
                MPI.COMM_WORLD.Isend(new int[]{value}, 0, 1, MPI.INT, 2, 0);
            }
        }

        // ассинхронное получение и сортировка в блоках
        if (rank == 1 || rank == 2) {
            long blockStart = System.currentTimeMillis();

            // считаем, сколько отправили именно этому процессу
            int expectedSenders = (rank == 1) ? (mid - start + 1) : (end - mid);

            Request[] requests = new Request[expectedSenders];
            int[] numbers = new int[expectedSenders];

            int idx = 0;
            for (int i = start; i <= end; i++) {
                if ((rank == 1 && i <= mid) || (rank == 2 && i > mid)) {
                    requests[idx] = MPI.COMM_WORLD.Irecv(numbers, idx, 1, MPI.INT, i, 0);
                    idx++;
                }
            }

            Request.Waitall(requests); // проверка завершения всех обменов

            // сортировка и отправка результатов на ранг 0
            Arrays.sort(numbers);
            MPI.COMM_WORLD.Isend(numbers, 0, numbers.length, MPI.INT, 0, 0);
        }

        // объединение результатов в rank=0
        if (rank == 0) {
            int[] list1 = null, list2 = null;
            Status status;

            // принимаем от процесса 1
            while (true) {
                status = MPI.COMM_WORLD.Iprobe(1, 0);
                if (status != null) {
                    list1 = new int[status.Get_count(MPI.INT)];
                    MPI.COMM_WORLD.Recv(list1, 0, list1.length, MPI.INT, 1, 0);
                    break;
                }
            }
            // принимаем от процесса 2
            while (true) {
                status = MPI.COMM_WORLD.Iprobe(2, 0);
                if (status != null) {
                    list2 = new int[status.Get_count(MPI.INT)];
                    MPI.COMM_WORLD.Recv(list2, 0, list2.length, MPI.INT, 2, 0);
                    break;
                }
            }

            // слияние двух отсортированных частей
            int[] mergedList = new int[list1.length + list2.length];
            int i = 0, j = 0, k = 0;
            while (i < list1.length && j < list2.length) {
                if (list1[i] <= list2[j]) mergedList[k++] = list1[i++];
                else mergedList[k++] = list2[j++];
            }
            while (i < list1.length) mergedList[k++] = list1[i++];
            while (j < list2.length) mergedList[k++] = list2[j++];

            long endTime = System.currentTimeMillis();
            System.out.println("Program finished in " + (endTime - startTime) + " ms");

            System.out.println("Final merged list:");
            for (int num : mergedList) {
                System.out.print(num + " ");
            }
            System.out.println();
        }

        MPI.Finalize();
    }
}
