package code.assets.config.batch;

import com.querydsl.jpa.impl.JPAQuery;
import com.querydsl.jpa.impl.JPAQueryFactory;
import jakarta.persistence.EntityManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.database.AbstractPagingItemReader;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.util.ClassUtils;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

@Slf4j
public class QuerydslPagingItemReader<T> extends AbstractPagingItemReader<T> {

    private final EntityManager entityManager;
    private final Function<JPAQueryFactory, JPAQuery<T>> queryFunction;
    private boolean transacted = true;

    public QuerydslPagingItemReader(EntityManager entityManager,
                                    Function<JPAQueryFactory, JPAQuery<T>> queryFunction,
                                    int pageSize) {
        this.entityManager = entityManager;
        this.queryFunction = queryFunction;
        setPageSize(pageSize);
        setName(ClassUtils.getShortName(QuerydslPagingItemReader.class));
    }

    public void setTransacted(boolean transacted) {
        this.transacted = transacted;
    }

    @Override
    protected void doReadPage() {
        if (results == null) {
            results = new CopyOnWriteArrayList<>();
        } else {
            results.clear();
        }

        try {
            // 현재 영속성 컨텍스트를 비워 DB와 동기화
            // 이전 청크에서 처리된 내용이 현재 Reader에 영향을 주지 않도록 함.
            if (entityManager.isOpen()) {
                entityManager.clear(); // 영속성 컨텍스트 초기화
            }

            JPAQueryFactory queryFactory = new JPAQueryFactory(entityManager);

            JPAQuery<T> query = queryFunction.apply(queryFactory)
                    .offset((long) getPage() * getPageSize())
                    .limit(getPageSize());

            List<T> queryResult = query.fetch();
            results.addAll(queryResult);

            log.debug("Read page {} with {} results", getPage(), queryResult.size());

        } catch (Exception e) {
            throw new DataAccessResourceFailureException("Failed to read page", e);
        }
    }
}