package ru.yandex.practicum.order.client;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.client.dto.ReserveRequest;
import ru.yandex.practicum.order.client.dto.ReserveResponse;

@Component
public class InventoryClientFallback implements InventoryClient {

    @Override
    public ReserveResponse reserve(ReserveRequest request) {
        return new ReserveResponse(false, 0, "Сервис склада недоступен");
    }
}
