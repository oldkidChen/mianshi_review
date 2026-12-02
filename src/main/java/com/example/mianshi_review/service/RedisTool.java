package com.example.mianshi_review.service;

import jakarta.annotation.Resource;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class RedisTool {

    @Resource
    private RedisTemplate redisTemplate;

    private static final int MAX_SHARD_COUNT = 10;

    // 签到
    public boolean checkIn(Integer userId){
        String today = LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE);
        int[] shardAndOffset = calShardAndOffset(userId);
        int shard = shardAndOffset[0];
        int offset = shardAndOffset[1];
        // sign:分片：日期，value存根据用户id计算出来的offset
        String key = "sign:"+shard+":"+ today;
        Boolean exist = redisTemplate.opsForValue().getBit(key,offset);
        if(!exist){
            redisTemplate.opsForValue().setBit(key,offset,true);
        }
        return !exist;
    }

    // 查询userId在某段时间有无签到
    public boolean checkUserIdByDateCycle(Integer userId, LocalDate startDate, LocalDate endDate){
        if (userId == null){return false;}
        List<String> dateList = getDateCycleList(startDate, endDate);
        if (dateList.isEmpty()){return false;}
        int[] shardAndOffset = calShardAndOffset(userId);
        int shard = shardAndOffset[0];
        int offset = shardAndOffset[1];
        boolean exist = false;
        for (String date : dateList){
            String key = "sign:"+ shard+":"+ date;
            exist = redisTemplate.opsForValue().getBit(key,offset);
            if (exist) break;
        }

        return exist;
    }

    // 查询userId在某天有无签到
    public boolean checkUserIdByDate(Integer userId, LocalDate date){
        if (userId == null){return false;}
        String dateStr = date.format(DateTimeFormatter.ISO_LOCAL_DATE);
        int [] shardAndOffset = calShardAndOffset(userId);
        int shard = shardAndOffset[0];
        int offset = shardAndOffset[1];
        String key = "sign:"+ shard+":"+ dateStr;
        Boolean exist = redisTemplate.opsForValue().getBit(key,offset);
        if (exist){
            return true;
        }
        return false;
    }

    // 查询某段时间签到人数（按人去重：这段时间内至少签到过一次的人数）
    public int getCountForDateCycle(LocalDate startDate, LocalDate endDate){
        List<String> dateList = getDateCycleList(startDate, endDate);
        if (dateList.isEmpty()){return 0;}

        long total = 0;
        for (int shard = 0; shard < MAX_SHARD_COUNT; shard++){
            // 这个分片在这段时间内的所有 bitmap
            List<byte[]> sourceKeys = new ArrayList<>(dateList.size());
            for (String date : dateList){
                sourceKeys.add(serializeKey("sign:"+ shard+":"+ date));
            }
            // 同一个人只会落在一个分片里，所以：分片内先按天 OR 去重 -> BITCOUNT -> 各分片人数相加
            // 就是这段时间的总签到人数。不要把所有分片 OR 成一张图：bitmap 的位是"分片内 offset"，
            // 各分片是独立位空间，混在一起算依赖 offset 公式恰好不撞位，换个 offset 算法就会少算。
            byte[] destKey = serializeKey("sign:union:"+ shard+":"+ UUID.randomUUID());

            Long count = (Long) redisTemplate.execute((RedisCallback<Long>) conn -> {
                // OR 完的临时 bitmap 里，bit 为 1 的就是这段时间签到过的人
                conn.bitOp(RedisStringCommands.BitOperation.OR, destKey, sourceKeys.toArray(new byte[0][]));
                Long c = conn.bitCount(destKey, 0, -1); // 0 -1 = 整个 bitmap
                conn.del(destKey); // 临时 key 用完即删，避免脏数据占用内存
                return c;
            });
            if (count != null){
                total += count;
            }
        }
        return (int) total;
    }

    // 查询某天签到人数（各分片 offset 空间独立，直接相加即可）
    public int getCountForDate(LocalDate date){
        if (date == null){return 0;}
        String dateStr = date.format(DateTimeFormatter.ISO_LOCAL_DATE);

        long total = 0;
        for (int shard = 0; shard < MAX_SHARD_COUNT; shard++){
            byte[] key = serializeKey("sign:"+ shard+":"+ dateStr);
            Long count = (Long) redisTemplate.execute((RedisCallback<Long>) conn -> conn.bitCount(key, 0, -1));
            if (count != null){
                total += count;
            }
        }
        return (int) total;
    }

    // 计算用户分片和偏移量
    public int[] calShardAndOffset(Integer userId){
        int[] calShardAndOffset = new int[2];
        calShardAndOffset[0] = userId%MAX_SHARD_COUNT;
        calShardAndOffset[1] = userId%100000000;
        return calShardAndOffset;
    }

    // 计算开始日期-结束日期的所有日期
    public List<String> getDateCycleList(LocalDate startDate, LocalDate endDate){
        if (startDate == null || endDate == null){return new ArrayList<>();}
        if (startDate.isAfter(endDate)){return new ArrayList<>();}
        List<String> list = new ArrayList<>();

        while (!startDate.isAfter(endDate)){
            String startDateStr = startDate.format(DateTimeFormatter.ISO_LOCAL_DATE);
            list.add(startDateStr);
            startDate = startDate.plusDays(1);
        }

        return list;
    }

    // 用 RedisTemplate 自己的 key 序列化器，保证和 checkIn 里 setBit 写进去的 key 完全一致
    // （项目里没配序列化器，默认是 JdkSerializationRedisSerializer，直接写字符串二进制会换成另一个 key）
    private byte[] serializeKey(String key){
        return redisTemplate.getKeySerializer().serialize(key);
    }

}
