

import mpi.MPI;
import mpi.Request;

public class Main {

    private static final int TAG_RANK = 101;
    private static final int TAG_SUM  = 202;

    public static void main(String[] args) {
        MPI.Init(args);
        int rank = MPI.COMM_WORLD.Rank();
        int size = MPI.COMM_WORLD.Size();

        // Параметры запуска: mode=blocking|nonblocking, algo=sendrecv|token
        String mode = "blocking";
        String algo = "token"; // по умолчанию — задание 2 (сумма по кольцу)
        for (String a : args) {
            if (a.startsWith("mode=")) mode = a.substring(5);
            if (a.startsWith("algo=")) algo = a.substring(5);
        }

        int left  = (rank - 1 + size) % size;
        int right = (rank + 1) % size;

        MPI.COMM_WORLD.Barrier();
        double t0 = MPI.Wtime();

        if (algo.equals("sendrecv")) {
            // Часть 1: передача ранга соседу по кольцу
            if (mode.equals("blocking")) {
                passRankBlocking(rank, left, right);
            } else {
                passRankNonblocking(rank, left, right);
            }
        } else {
            // Часть 2: сумма рангов по кольцу (одно «кольцевое» сообщение)
            if (mode.equals("blocking")) {
                int total = tokenSumBlocking(rank, left, right, size);
                if (rank == 0) {
                    System.out.printf("[blocking] sum=%d expected=%d%n", total, size * (size - 1) / 2);
                }
            } else {
                int total = tokenSumNonblocking(rank, left, right, size);
                if (rank == 0) {
                    System.out.printf("[nonblocking] sum=%d expected=%d%n", total, size * (size - 1) / 2);
                }
            }
        }

        MPI.COMM_WORLD.Barrier();
        double t1 = MPI.Wtime();
        if (rank == 0) {
            System.out.printf("mode=%s algo=%s N=%d time=%.6f s%n", mode, algo, size, (t1 - t0));
        }
        MPI.Finalize();
    }

    // -------- ЧАСТЬ 1. Передача ранга соседу по кольцу --------

    // Блокирующий: Sendrecv — безопасно (без дедлока)
    static void passRankBlocking(int rank, int left, int right) {
        int[] send = new int[]{rank};
        int[] recv = new int[1];
        MPI.COMM_WORLD.Sendrecv(
                send, 0, 1, MPI.INT, right, TAG_RANK,
                recv, 0, 1, MPI.INT, left,  TAG_RANK
        );
        System.out.printf("P%d got %d from P%d (blocking)\n", rank, recv[0], left);
    }

    // Неблокирующий: Irecv + Isend + Waitall
    static void passRankNonblocking(int rank, int left, int right) {
        int[] send = new int[]{rank};
        int[] recv = new int[1];
        Request rcv = MPI.COMM_WORLD.Irecv(recv, 0, 1, MPI.INT, left, TAG_RANK);
        Request snd = MPI.COMM_WORLD.Isend(send, 0, 1, MPI.INT, right, TAG_RANK);
        Request.Waitall(new Request[]{rcv, snd});
        System.out.printf("P%d got %d from P%d (nonblocking)\n", rank, recv[0], left);
    }

    // -------- ЧАСТЬ 2. Сумма рангов по кольцу (задание слайда) --------
    // Идея слайда: один «токен» ходит по кольцу.
    // Каждый процесс после приёма прибавляет свой rank и пересылает дальше.
    // Пересылки прекращаются, когда токен вернулся к P0 (там получим сумму всех рангов).

    // Блокирующий: Recv/Send
    static int tokenSumBlocking(int rank, int left, int right, int size) {
        int s = 0;
        int[] buf = new int[1];

        if (rank == 0) {
            // стартуем токен значением 0 (или своим ранком — эквивалентно, т.к. 0)
            buf[0] = 0;
            MPI.COMM_WORLD.Send(buf, 0, 1, MPI.INT, right, TAG_SUM);

            // Получаем назад после прохода по всем процессам
            for (int i = 0; i < size - 1; i++) {
                MPI.COMM_WORLD.Recv(buf, 0, 1, MPI.INT, left, TAG_SUM);
                s = buf[0]; // у P0 s — текущее накопленное значение
                if (i < size - 2) {
                    // Прогоняем дальше до последнего шага (добавление P0 = 0 ничего не меняет)
                    MPI.COMM_WORLD.Send(buf, 0, 1, MPI.INT, right, TAG_SUM);
                }
            }
            return s;
        } else {
            for (int i = 0; i < size - 1; i++) {
                MPI.COMM_WORLD.Recv(buf, 0, 1, MPI.INT, left, TAG_SUM);
                buf[0] = buf[0] + rank; // «рассчитанное значение» = принятое + мой ранг
                s = buf[0];
                MPI.COMM_WORLD.Send(buf, 0, 1, MPI.INT, right, TAG_SUM);
            }
            return s; // у не-нулевых — последнее отправленное ими значение
        }
    }

    // Неблокирующий: Irecv/Isend + Wait
    static int tokenSumNonblocking(int rank, int left, int right, int size) {
        int s = 0;
        int[] buf = new int[1];

        if (rank == 0) {
            buf[0] = 0;
            Request start = MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, right, TAG_SUM);
            start.Wait(); // запустили токен

            for (int i = 0; i < size - 1; i++) {
                Request rcv = MPI.COMM_WORLD.Irecv(buf, 0, 1, MPI.INT, left, TAG_SUM);
                rcv.Wait();
                s = buf[0];
                if (i < size - 2) {
                    Request snd = MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, right, TAG_SUM);
                    snd.Wait();
                }
            }
            return s;
        } else {
            for (int i = 0; i < size - 1; i++) {
                Request rcv = MPI.COMM_WORLD.Irecv(buf, 0, 1, MPI.INT, left, TAG_SUM);
                rcv.Wait();
                buf[0] = buf[0] + rank;
                s = buf[0];
                Request snd = MPI.COMM_WORLD.Isend(buf, 0, 1, MPI.INT, right, TAG_SUM);
                snd.Wait();
            }
            return s;
        }
    }
}
