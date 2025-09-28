link = -lcppkafka -lrdkafka++ -ljsoncpp -pthread -lrdkafka

all:main


main: main.cpp InventoryDeductedEvent.h InventoryServiceConsumer.h \
		NotificationServiceConsumer.h OrderCreatedEvent.h \
		Orderevent.h OrderServiceProducer.h PaymentResultEvent.h \
		PaymentServiceConsumer.h  logConsumer.h logProducer.h \
		CompleteOrderSystem.h 
	g++ -o main main.cpp -g $(link)
		
clean:
	rm -f main