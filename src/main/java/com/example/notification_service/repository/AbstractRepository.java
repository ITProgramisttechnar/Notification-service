package com.example.notification_service.repository;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.repository.NoRepositoryBean;

import java.util.List;
import java.util.UUID;

@NoRepositoryBean
public interface AbstractRepository<T> extends JpaRepository<T, UUID> {

    boolean existsByKeyAndValue(String key, String value);
    List<T> findByProcessedFalseOrderByCreatedAtAsc(Pageable pageable);
}
