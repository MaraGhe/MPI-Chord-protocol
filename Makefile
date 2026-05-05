CC = mpicc
TARGET = ChordMPI
CFLAGS = -Wall -Wextra -O2
SRC = ChordMPI.c

all: build

build: $(SRC)
	$(CC) $(CFLAGS) $(SRC) -o $(TARGET)

clean:
	rm -f $(TARGET) *.o

.PHONY: all clean run
