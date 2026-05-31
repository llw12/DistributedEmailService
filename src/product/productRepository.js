class ProductRepository {
  constructor(redis) {
    this.redis = redis;
  }

  async stockIn(product) {
  const key = this.productKey(product.sku);
  const now = new Date().toISOString();

  const nextQuantity = await this.redis.hincrby(
    key,
    "quantity",
    product.quantity
  );

  await this.redis.hset(key, {
    sku: product.sku,
    name: product.name,
    updatedAt: now
  });

  return {
    sku: product.sku,
    name: product.name,
    quantity: nextQuantity,
    addedQuantity: product.quantity,
    updatedAt: now
  };
}

  async findBySku(sku) {
    const data = await this.redis.hgetall(this.productKey(sku));
    if (!data || !data.sku) {
      return null;
    }

    return {
      ...data,
      quantity: Number(data.quantity)
    };
  }

  productKey(sku) {
    return `product:${sku}`;
  }
}

module.exports = { ProductRepository };
