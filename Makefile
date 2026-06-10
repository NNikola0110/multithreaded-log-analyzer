CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread
TARGET  = logproc
SRC     = logproc.c

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $(TARGET) $(SRC)

clean:
	rm -f $(TARGET)

.PHONY: clean
